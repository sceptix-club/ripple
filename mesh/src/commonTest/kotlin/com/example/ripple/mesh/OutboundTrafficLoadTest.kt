package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Simulated cross-link F14 load tests.
 *
 * Uses in-memory controllers and a fake monotonic clock (no real BLE/Wi-Fi Direct/BlueZ
 * transport writers are wired yet).
 */
class OutboundTrafficLoadTest {
    private class FakeClock(var nowNanos: Long = 0L) : MonotonicClock {
        override fun nowNanos(): Long = nowNanos
    }

    @Test
    fun saturatingLinkADoesNotBlockLinkBAndEnforcesSharedNodeByteLimits() {
        val clock = FakeClock()
        val sharedBudget = NodeByteBudget.withDefaultLimits()
        val sharedPingLimiter = TokenBucketRateLimiter.forPing(clock)
        val diagnostics = MeshDiagnostics()

        val linkACapacity = LinkFrameCapacity.withDefaultLimits()
        val linkAScheduler = OutboundLinkScheduler<String, String>(linkACapacity, sharedBudget)
        val linkA = OutboundTrafficController(
            linkCapacity = linkACapacity,
            nodeBudget = sharedBudget,
            scheduler = linkAScheduler,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )

        val linkBCapacity = LinkFrameCapacity.withDefaultLimits()
        val linkBScheduler = OutboundLinkScheduler<String, String>(linkBCapacity, sharedBudget)
        val linkB = OutboundTrafficController(
            linkCapacity = linkBCapacity,
            nodeBudget = sharedBudget,
            scheduler = linkBScheduler,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )

        // Phase 1: Saturate link A's 28 data slots (28 * 10,000 = 280,000 bytes).
        val linkASources = listOf("PEER-A1-SECRET", "PEER-A2-SECRET", "PEER-A3-SECRET")
        repeat(28) { idx ->
            val kind = if (idx % 2 == 0) OutboundTrafficKind.LOCAL_DATA else OutboundTrafficKind.RELAY_DATA
            val source = linkASources[idx % linkASources.size]
            assertEquals(
                AdmissionResult.Admitted,
                linkA.submit(source, "SECRET-PAYLOAD-$idx", 10_000L, kind, neighbour = "RELAY-NEIGHBOUR-A"),
            )
        }

        // Data slot 29 on link A: local deferred, relay dropped & counted.
        assertEquals(
            AdmissionResult.Deferred(DeferReason.LINK_FULL),
            linkA.submit("LOCAL-A", "SECRET-PAYLOAD-OVER", 10_000L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.LINK_FULL),
            linkA.submit("ORIGIN-X", "RAW-FRAME-BYTES", 10_000L, OutboundTrafficKind.RELAY_DATA, neighbour = "RELAY-NEIGHBOUR-A"),
        )
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        // All 4 reserved control/ACK slots on link A remain available (4 * 1,000 = 4,000 bytes).
        assertEquals(
            AdmissionResult.Admitted,
            linkA.submit("CTRL-A", "CRYPTO-KEY-1", 1_000L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkA.submit("CTRL-A", "CRYPTO-KEY-2", 1_000L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkA.submit("PING-A", "PING-1", 1_000L, OutboundTrafficKind.PING),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkA.submit("PING-A", "PING-2", 1_000L, OutboundTrafficKind.PING),
        )
        // Link A is completely full (32/32).
        assertEquals(
            AdmissionResult.Deferred(DeferReason.LINK_FULL),
            linkA.submit("CTRL-A", "CTRL-OVER", 1_000L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.LINK_FULL),
            linkA.submit("PING-A", "PING-OVER", 1_000L, OutboundTrafficKind.PING),
        )
        assertEquals(32, linkACapacity.snapshot().totalUsed)
        assertEquals(28, linkACapacity.snapshot().dataUsed)
        assertEquals(4, linkACapacity.snapshot().controlUsed)
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        // Phase 2: While link A stays saturated, link B continues admitting, scheduling fairly,
        // holding capacity until release, and delivering frames in FIFO-per-source round-robin order.
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-SRC-1", "B1-1", 500L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-SRC-1", "B1-2", 500L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-SRC-2", "B2-1", 500L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-SRC-2", "B2-2", 500L, OutboundTrafficKind.LOCAL_DATA),
        )

        val firstB = assertNotNull(linkB.pollNext())
        assertEquals("B1-1", firstB.payload)
        // Reservations remain held after pollNext() until release().
        assertEquals(4, linkBCapacity.snapshot().totalUsed)
        assertEquals(284_000L + 2_000L, sharedBudget.snapshot().totalBytesUsed)
        assertTrue(firstB.release())
        assertFalse(firstB.release())

        val restB = drainAndRelease(linkB)
        assertEquals(listOf("B2-1", "B1-2", "B2-2"), restB)
        assertEquals(0, linkBCapacity.snapshot().totalUsed)
        assertEquals(32, linkACapacity.snapshot().totalUsed)
        assertEquals(284_000L, sharedBudget.snapshot().totalBytesUsed)

        // Phase 3: Saturate the shared 1 MiB node byte budget using link B while link A holds 284,000 bytes.
        // Remaining shared data budget: 983,040 - 280,000 = 703,040 bytes (20 * 35,000 + 3,040 = 21 slots).
        repeat(20) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                linkB.submit("B-BULK", "BULK-$idx", 35_000L, OutboundTrafficKind.LOCAL_DATA),
            )
        }
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-BULK", "BULK-FINAL", 3_040L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(983_040L, sharedBudget.snapshot().dataBytesUsed)

        // One more data byte on link B fails with NODE_BUDGET_FULL (local deferred, relay dropped).
        assertEquals(
            AdmissionResult.Deferred(DeferReason.NODE_BUDGET_FULL),
            linkB.submit("B-BULK", "OVER-DATA", 1L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.NODE_BUDGET_FULL),
            linkB.submit("B-RELAY", "OVER-RELAY", 1L, OutboundTrafficKind.RELAY_DATA, neighbour = "RELAY-NEIGHBOUR-B"),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // Node control/ACK reserve (65,536 bytes total - 4,000 already held on link A = 61,536 bytes) remains usable.
        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("B-CTRL", "CTRL-FILL", 61_536L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        assertEquals(1_048_576L, sharedBudget.snapshot().totalBytesUsed)
        assertEquals(65_536L, sharedBudget.snapshot().controlBytesUsed)

        // One more byte of PING fails with NODE_BUDGET_FULL and does NOT count as a relay drop.
        assertEquals(
            AdmissionResult.Dropped(DropReason.NODE_BUDGET_FULL),
            linkB.submit("B-PING", "PING-OVER-BUDGET", 1L, OutboundTrafficKind.PING),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // Phase 4: Verify diagnostics peaks and privacy (no sensitive markers retained).
        val snap = diagnostics.snapshot()
        assertEquals(2L, snap.relayDrops)
        assertEquals(32, snap.peakQueuedFrames)
        assertEquals(32, snap.peakOutstandingFrames)
        assertEquals(1_048_576L, snap.peakOutstandingBytes)

        val summary = snap.toString()
        for (marker in listOf("SECRET-PAYLOAD", "PEER-A1-SECRET", "RAW-FRAME-BYTES", "CRYPTO-KEY", "RELAY-NEIGHBOUR")) {
            assertFalse(marker in summary, "Diagnostics summary must not contain '$marker': $summary")
        }

        // Release everything across both links and confirm exact return to zero.
        drainAndRelease(linkA)
        drainAndRelease(linkB)
        assertEquals(0, linkA.queuedCount())
        assertEquals(0, linkB.queuedCount())
        assertEquals(0, linkACapacity.snapshot().totalUsed)
        assertEquals(0, linkBCapacity.snapshot().totalUsed)
        assertEquals(0L, sharedBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun pingRateLimitRemainsIndependentOfRelayBurstAndSeparateAcrossLinks() {
        val clock = FakeClock()
        val sharedBudget = NodeByteBudget.withDefaultLimits()
        val sharedPingLimiter = TokenBucketRateLimiter.forPing(clock)
        val diagnostics = MeshDiagnostics()

        val linkA = OutboundTrafficController<String, String>(
            linkCapacity = LinkFrameCapacity(maxTotalFrames = 64, reservedControlFrames = 8),
            nodeBudget = sharedBudget,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )
        val linkB = OutboundTrafficController<String, String>(
            linkCapacity = LinkFrameCapacity(maxTotalFrames = 64, reservedControlFrames = 8),
            nodeBudget = sharedBudget,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )

        // Exhaust link A's relay burst (32 frames from one neighbour).
        repeat(32) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                linkA.submit("origin-$idx", "R-$idx", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "PEER-A"),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            linkA.submit("origin-over", "R-OVER", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "PEER-A"),
        )
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        // Link B still delivers all 8 PINGs and local traffic while link A's relay bucket is exhausted.
        repeat(8) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                linkB.submit("ping", "P-$idx", 20L, OutboundTrafficKind.PING),
            )
        }
        // 9th PING (even on link A) is rejected by the separate PING bucket and does not add to relayDrops.
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            linkA.submit("ping", "P-OVER", 20L, OutboundTrafficKind.PING),
        )
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        assertEquals(
            AdmissionResult.Admitted,
            linkB.submit("local", "L-1", 50L, OutboundTrafficKind.LOCAL_DATA),
        )
        drainAndRelease(linkB)
        drainAndRelease(linkA)

        // Advance 1 second: relay refills 16, PING refills 8.
        clock.nowNanos += 1_000_000_000L
        repeat(16) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                linkA.submit("origin-r-$idx", "RR-$idx", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "PEER-A"),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            linkA.submit("origin-r-over", "RR-OVER", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "PEER-A"),
        )
        repeat(8) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                linkB.submit("ping", "PR-$idx", 20L, OutboundTrafficKind.PING),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            linkB.submit("ping", "PR-OVER", 20L, OutboundTrafficKind.PING),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        drainAndRelease(linkA)
        drainAndRelease(linkB)
        assertEquals(0L, sharedBudget.snapshot().totalBytesUsed)
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentCrossLinkLoadRespectsAllLimitsAndReturnsAccountingToZero() {
        val sharedBudget = NodeByteBudget.withDefaultLimits()
        val sharedPingLimiter = TokenBucketRateLimiter.forPing(FakeClock())
        val diagnostics = MeshDiagnostics()

        val linkACapacity = LinkFrameCapacity.withDefaultLimits()
        val linkA = OutboundTrafficController<Int, Int>(
            linkCapacity = linkACapacity,
            nodeBudget = sharedBudget,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(FakeClock()) },
        )
        val linkBCapacity = LinkFrameCapacity.withDefaultLimits()
        val linkB = OutboundTrafficController<Int, Int>(
            linkCapacity = linkBCapacity,
            nodeBudget = sharedBudget,
            diagnostics = diagnostics,
            pingLimiter = sharedPingLimiter,
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(FakeClock()) },
        )

        val producersPerLink = 4
        val attemptsPerProducer = 50
        val rolePicker = AtomicInt(0)
        val doneA = AtomicInt(0)
        val doneB = AtomicInt(0)
        val admittedA = AtomicInt(0)
        val admittedB = AtomicInt(0)
        val consumedA = AtomicInt(0)
        val consumedB = AtomicInt(0)

        runConcurrently(workerCount = (producersPerLink * 2) + 2) {
            val role = rolePicker.fetchAndAdd(1)
            when (role) {
                0 -> consumeAll(linkA, linkACapacity, sharedBudget, doneA, producersPerLink, consumedA)
                1 -> consumeAll(linkB, linkBCapacity, sharedBudget, doneB, producersPerLink, consumedB)
                in 2 until (2 + producersPerLink) -> {
                    val source = role % 3
                    repeat(attemptsPerProducer) { seq ->
                        val kind = if (seq % 2 == 0) OutboundTrafficKind.RELAY_DATA else OutboundTrafficKind.LOCAL_DATA
                        if (linkA.submit(source, seq, 4_096L, kind, neighbour = source) == AdmissionResult.Admitted) {
                            assertTrue(admittedA.fetchAndAdd(1) >= 0)
                        }
                    }
                    assertTrue(doneA.fetchAndAdd(1) < producersPerLink)
                }

                else -> {
                    val source = role % 3
                    repeat(attemptsPerProducer) { seq ->
                        val kind = when (seq % 4) {
                            0 -> OutboundTrafficKind.CONTROL_OR_ACK
                            1 -> OutboundTrafficKind.PING
                            else -> OutboundTrafficKind.LOCAL_DATA
                        }
                        if (linkB.submit(source, seq, 1_024L, kind) == AdmissionResult.Admitted) {
                            assertTrue(admittedB.fetchAndAdd(1) >= 0)
                        }
                    }
                    assertTrue(doneB.fetchAndAdd(1) < producersPerLink)
                }
            }
        }

        assertEquals(admittedA.load(), consumedA.load())
        assertEquals(admittedB.load(), consumedB.load())
        assertEquals(0, linkA.queuedCount())
        assertEquals(0, linkB.queuedCount())
        assertNull(linkA.pollNext())
        assertNull(linkB.pollNext())
        assertEquals(0, linkACapacity.snapshot().totalUsed)
        assertEquals(0, linkBCapacity.snapshot().totalUsed)
        assertEquals(0L, sharedBudget.snapshot().totalBytesUsed)

        val snap = diagnostics.snapshot()
        assertTrue(snap.peakQueuedFrames in 0..32)
        assertTrue(snap.peakOutstandingFrames in 0..32)
        assertTrue(snap.peakOutstandingBytes in 0L..1_048_576L)
    }

    @OptIn(ExperimentalAtomicApi::class)
    private fun consumeAll(
        controller: OutboundTrafficController<Int, Int>,
        linkCapacity: LinkFrameCapacity,
        sharedBudget: NodeByteBudget,
        doneProducers: AtomicInt,
        expectedProducers: Int,
        consumedCount: AtomicInt,
    ) {
        while (doneProducers.load() < expectedProducers || controller.queuedCount() > 0) {
            val frame = controller.pollNext() ?: continue
            val linkSnap = linkCapacity.snapshot()
            val budgetSnap = sharedBudget.snapshot()
            assertTrue(linkSnap.dataUsed <= linkCapacity.maxDataFrames)
            assertTrue(linkSnap.totalUsed <= linkCapacity.maxTotalFrames)
            assertTrue(budgetSnap.dataBytesUsed <= sharedBudget.maxDataBytes)
            assertTrue(budgetSnap.totalBytesUsed <= sharedBudget.maxTotalBytes)
            assertTrue(frame.release())
            assertFalse(frame.release())
            assertTrue(consumedCount.fetchAndAdd(1) >= 0)
        }
    }

    private fun <S : Any, T> drainAndRelease(controller: OutboundTrafficController<S, T>): List<T> {
        val payloads = mutableListOf<T>()
        while (true) {
            val frame = controller.pollNext() ?: break
            payloads.add(frame.payload)
            assertTrue(frame.release())
        }
        return payloads
    }
}
