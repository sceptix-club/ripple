package com.example.ripple.mesh.benchmark

import kotlin.test.*

class DesktopScenarioTest {
    @Test fun interruptedRequestAndIndependentReplies() {
        val request = Message("request", 'A', 'W')
        val first = Message("part1", 'W', 'A')
        val second = first.copy(id = "part2")
        val sim = MeshSimulation(listOf("AB","BW"), true) {
            // Disconnect after acceptance. Later lose just the last part's receipt.
            when {
                it.from == 'W' && it.time < 5000 -> null
                it.frame.message == second && it.frame.ack && it.frame.round == 0 -> null
                else -> 10L
            }
        }
        sim.submit(request)
        sim.run()
        assertEquals(15040L, sim.metrics.receipts[request])
        sim.submit(first)
        sim.submit(second)
        sim.run()
        assertEquals(setOf(request, first, second), sim.metrics.commits.keys)
        assertEquals(40L, sim.metrics.receipts[first])
        assertEquals(15040L, sim.metrics.receipts[second])
        assertEquals(2, sim.metrics.retries)
    }

    @Test fun desktopNeverRelays() {
        val sim = MeshSimulation(listOf("AW","WB"), true)
        sim.submit(Message("blocked", 'A', 'B'))
        sim.run()
        assertTrue(sim.metrics.commits.isEmpty())
    }
}
