package com.example.ripple.mesh.benchmark

import kotlin.test.*

class BenchmarkTest {
    private val reference = listOf("AB", "BC", "AD", "BE", "CF")
    private val text = Message("one", 'A', 'C')

    @Test fun referenceCounts() {
        for (reuse in listOf(false, true)) {
            val writes = mutableListOf<Write>()
            val sim = MeshSimulation(reference, reuse) { writes.add(it); 10L }
            sim.submit(text)
            sim.submit(text.copy(id = "two"), 100)
            sim.run()
            assertEquals(if (reuse) listOf(5, 4) else listOf(6, 6),
                writes.groupingBy { it.frame.message.id }.eachCount().values.toList())
            assertEquals(2, sim.metrics.commits.size)
            assertEquals(listOf(40L, 40L), sim.metrics.receipts.values.toList())
            assertEquals(if (reuse) 1479L else 1908L, sim.metrics.bytes)
        }
    }

    @Test fun retryAfterLostReceipt() {
        val sim = MeshSimulation(reference, true) {
            if (it.frame.ack && it.frame.round == 0) null else 10L
        }
        sim.submit(text)
        sim.run()
        assertEquals(1, sim.metrics.commits.size)
        assertEquals(1, sim.metrics.retries)
        assertEquals(15040L, sim.metrics.receipts[text])
    }

    @Test fun failedVerificationAndExpiry() {
        for (ack in listOf(false, true)) {
            val sim = MeshSimulation(reference, true, verify = { it.frame.ack != ack })
            sim.submit(text)
            sim.run()
            assertEquals(if (ack) 1 else 0, sim.metrics.commits.size)
            assertNull(sim.metrics.p95)
        }
        val late = MeshSimulation(listOf("AC"), true) { if (it.frame.ack) 600000L else 1L }
        late.submit(text)
        late.run()
        assertTrue(late.metrics.receipts.isEmpty())
    }

    @Test fun diamondAndCycleWithReordering() {
        val sim = MeshSimulation(listOf("AB","BC","AD","DC","BD"), false) {
            if (it.to == 'B') 100L else 5L
        }
        sim.submit(text)
        sim.run()
        assertEquals(mapOf(text to 2), sim.metrics.commits)
        assertEquals(20L, sim.metrics.receipts[text])
    }

    @Test fun hopBoundaryAndZeroDeliveries() {
        val sim = MeshSimulation(listOf("AB","BC","CD","DE","EF"), false)
        sim.submit(Message("far", 'A', 'F'))
        sim.run()
        assertNull(sim.metrics.bytesPerDelivery)
        assertEquals(3, sim.metrics.retries)
        sim.submit(Message("limit", 'A', 'E'))
        sim.run()
        assertEquals(4, sim.metrics.commits.values.single())
    }

    @Test fun failedHintFallsBackOnRetry() {
        val sim = MeshSimulation(listOf("AB","BC","AD","DC"), true) {
            if (it.time >= 100 && it.to == 'B') null else 10L
        }
        sim.submit(text)
        sim.submit(text.copy(id = "next"), 100)
        sim.run()
        assertEquals(listOf(40L, 15040L), sim.metrics.receipts.values.toList())
    }

    @Test fun expiredHintRestoresFlooding() {
        val sim = MeshSimulation(reference, true)
        sim.submit(text)
        sim.submit(text.copy(id = "later"), 60040)
        sim.run()
        assertEquals(10, sim.metrics.transmissions)
    }

    @Test fun congestedLinkLeavesRoomForReceiptsAndOtherPeers() {
        // Fake F14 admission for a burst with no drain until the first ACK.
        var pending = 0
        var reservedUsed = false
        val sim = MeshSimulation(listOf("AB", "AC"), false) {
            when {
                it.from != 'A' || it.to != 'B' || it.time >= 100 -> 10L
                !it.frame.ack && pending >= 28 -> null
                pending >= 32 -> null
                else -> {
                    pending++
                    if (it.frame.ack && pending > 28) reservedUsed = true
                    500L
                }
            }
        }
        repeat(32) { sim.submit(Message("burst$it", 'A', 'B')) }
        val fast = Message("fast", 'A', 'C')
        sim.submit(fast)
        sim.submit(Message("incoming", 'B', 'A'))
        sim.run()
        assertTrue(reservedUsed)
        assertEquals(4, sim.metrics.drops)
        assertEquals(20L, sim.metrics.receipts[fast])
        assertEquals(34, sim.metrics.receipts.size)
        assertFalse(sim.metrics.report().contains("burst"))
    }

    @Test fun pairedBenchmarks() {
        println("scenario,seed,reuse,submitted,commits,receipts,medianMs,p95Ms,frames,bytes,bytesPerCommit,meanHops,drops,retries")
        for (scenario in listOf("clean", "loss", "partition", "offline")) {
            for (seed in 1..3) for (reuse in listOf(false, true)) {
                fun replay(): String {
                    val sim = MeshSimulation(reference, reuse) {
                        // Key by logical write so extra flood copies cannot shift later draws.
                        val key = listOf(seed, it.frame, it.from, it.to).hashCode().ushr(1)
                        when {
                            scenario == "offline" -> null
                            scenario == "partition" && it.time in 5000L..11999L && it.to == 'C' -> null
                            scenario == "loss" && key % 13 == 0 -> null
                            scenario == "loss" -> 5L + key % 46
                            else -> 10L
                        }
                    }
                    repeat(20) { sim.submit(text.copy(id = it.toString()), it * 1000L) }
                    sim.run()
                    return sim.metrics.report()
                }
                val row = replay()
                assertEquals(row, replay())
                println("$scenario,$seed,$reuse,$row")
            }
        }
    }
}
