package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OutboundLinkSchedulerTest {
    @Test
    fun preservesFifoOrderWithinSingleSource() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A2", 20L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A3", 30L, OutboundTrafficClass.CONTROL_OR_ACK))

        val drained = drainAndRelease(scheduler)
        assertEquals(listOf("A1", "A2", "A3"), drained)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun rotatesFairlyAcrossMultipleSourcesInSingleRing() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        // Interleave DATA and CONTROL_OR_ACK to confirm a single round-robin ring
        // (no strict control/ACK dequeue priority).
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A2", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A3", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B1", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B2", 10L, OutboundTrafficClass.CONTROL_OR_ACK))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("C", "C1", 10L, OutboundTrafficClass.CONTROL_OR_ACK))

        val drained = drainAndRelease(scheduler)
        assertEquals(listOf("A1", "B1", "C1", "A2", "B2", "A3"), drained)
        assertEquals(0, scheduler.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun removesEmptySourceAndReEntersAtBackWithoutDuplication() {
        val scheduler = OutboundLinkScheduler<String, String>()

        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B1", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B2", 10L, OutboundTrafficClass.DATA))

        // Poll A1 -> A empties and is removed; B is at front.
        val first = assertNotNull(scheduler.pollNext())
        assertEquals("A1", first.payload)
        assertTrue(first.release())

        // Re-enqueue A twice -> A must join behind B and appear only once in the ring.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A2", 10L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A3", 10L, OutboundTrafficClass.DATA))

        val remaining = drainAndRelease(scheduler)
        assertEquals(listOf("B1", "A2", "B2", "A3"), remaining)
        assertNull(scheduler.pollNext())
    }

    @Test
    fun enforcesReservedControlCapacityOnLink() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        repeat(28) { idx ->
            assertEquals(
                EnqueueResult.Admitted,
                scheduler.enqueue("data-$idx", "D$idx", 100L, OutboundTrafficClass.DATA),
            )
        }
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.LINK_FULL),
            scheduler.enqueue("data-extra", "DX", 100L, OutboundTrafficClass.DATA),
        )

        repeat(4) { idx ->
            assertEquals(
                EnqueueResult.Admitted,
                scheduler.enqueue("ctrl-$idx", "C$idx", 100L, OutboundTrafficClass.CONTROL_OR_ACK),
            )
        }
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.LINK_FULL),
            scheduler.enqueue("ctrl-extra", "CX", 100L, OutboundTrafficClass.CONTROL_OR_ACK),
        )

        assertEquals(32, linkCapacity.snapshot().totalUsed)
        assertEquals(28, linkCapacity.snapshot().dataUsed)
        assertEquals(4, linkCapacity.snapshot().controlUsed)
        assertEquals(3_200L, nodeBudget.snapshot().totalBytesUsed)

        drainAndRelease(scheduler)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun nodeBudgetRejectionRollsBackLinkSlotReservation() {
        val linkCapacity = LinkFrameCapacity(maxTotalFrames = 4, reservedControlFrames = 1)
        val nodeBudget = NodeByteBudget(maxTotalBytes = 100L, reservedControlBytes = 20L)
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        // Too large for node data budget (maxDataBytes = 80), must not leak link slot.
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.NODE_BUDGET_FULL),
            scheduler.enqueue("A", "too-big", 81L, OutboundTrafficClass.DATA),
        )
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
        assertEquals(0, scheduler.queuedCount())

        // Exact data budget succeeds; another data frame fails and rolls back slot.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "ok", 80L, OutboundTrafficClass.DATA))
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.NODE_BUDGET_FULL),
            scheduler.enqueue("B", "no-bytes", 1L, OutboundTrafficClass.DATA),
        )
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(1, linkCapacity.snapshot().dataUsed)
        assertEquals(80L, nodeBudget.snapshot().totalBytesUsed)

        // Control reserve (20 bytes) is still intact and usable.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("C", "ctrl", 20L, OutboundTrafficClass.CONTROL_OR_ACK))
        assertEquals(2, linkCapacity.snapshot().totalUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        drainAndRelease(scheduler)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun invalidByteSizesThrowWithoutLeakingReservations() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        for (invalid in listOf(0L, -1L, Long.MIN_VALUE)) {
            assertFailsWith<IllegalArgumentException> {
                scheduler.enqueue("A", "bad", invalid, OutboundTrafficClass.DATA)
            }
            assertFailsWith<IllegalArgumentException> {
                scheduler.enqueue("A", "bad", invalid, OutboundTrafficClass.CONTROL_OR_ACK)
            }
        }

        assertEquals(0, scheduler.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun reservationsRemainHeldAfterDequeueUntilReleasedAndDoubleReleaseIsSafe() {
        val linkCapacity = LinkFrameCapacity(maxTotalFrames = 2, reservedControlFrames = 0)
        val nodeBudget = NodeByteBudget(maxTotalBytes = 100L, reservedControlBytes = 0L)
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 60L, OutboundTrafficClass.DATA))
        val inFlight = assertNotNull(scheduler.pollNext())
        assertEquals(0, scheduler.queuedCount())
        assertFalse(inFlight.isReleased)

        // Both slot and byte reservations stay held while frame is in flight.
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(60L, nodeBudget.snapshot().totalBytesUsed)
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.NODE_BUDGET_FULL),
            scheduler.enqueue("B", "B1", 41L, OutboundTrafficClass.DATA),
        )

        // Release frees both resources once; duplicate release/close are safe no-ops.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("C", "C1", 40L, OutboundTrafficClass.DATA))
        assertTrue(inFlight.release())
        assertTrue(inFlight.isReleased)
        assertFalse(inFlight.release())
        inFlight.close()

        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(40L, nodeBudget.snapshot().totalBytesUsed)

        val second = assertNotNull(scheduler.pollNext())
        second.close()
        assertTrue(second.isReleased)
        assertFalse(second.release())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun clearReleasesQueuedFramesWithoutAffectingInFlightFrames() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)

        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 100L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A2", 200L, OutboundTrafficClass.DATA))
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B1", 300L, OutboundTrafficClass.CONTROL_OR_ACK))

        val inFlight = assertNotNull(scheduler.pollNext())
        assertEquals("A1", inFlight.payload)
        assertEquals(2, scheduler.queuedCount())

        val clearedCount = scheduler.clear()
        assertEquals(2, clearedCount)
        assertEquals(0, scheduler.queuedCount())
        assertNull(scheduler.pollNext())

        // In-flight A1 remains unreleased and accounted for.
        assertFalse(inFlight.isReleased)
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        assertTrue(inFlight.release())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)

        // Calling clear() again on an empty queue is a no-op.
        assertEquals(0, scheduler.clear())
    }

    @Test
    fun twoSchedulersShareOneNodeBudgetWithIndependentLinkLimits() {
        val sharedBudget = NodeByteBudget(maxTotalBytes = 200L, reservedControlBytes = 50L)
        val linkACapacity = LinkFrameCapacity(maxTotalFrames = 32, reservedControlFrames = 4)
        val linkBCapacity = LinkFrameCapacity(maxTotalFrames = 32, reservedControlFrames = 4)
        val linkA = OutboundLinkScheduler<String, String>(linkACapacity, sharedBudget)
        val linkB = OutboundLinkScheduler<String, String>(linkBCapacity, sharedBudget)

        // Link A consumes 120 of the 150 shared data bytes.
        assertEquals(EnqueueResult.Admitted, linkA.enqueue("P1", "A-data", 120L, OutboundTrafficClass.DATA))
        // Link B can take the remaining 30 data bytes, but not 31.
        assertEquals(
            EnqueueResult.Rejected(EnqueueFailure.NODE_BUDGET_FULL),
            linkB.enqueue("P2", "B-too-much", 31L, OutboundTrafficClass.DATA),
        )
        assertEquals(0, linkBCapacity.snapshot().totalUsed)
        assertEquals(EnqueueResult.Admitted, linkB.enqueue("P2", "B-data", 30L, OutboundTrafficClass.DATA))
        // Link B can still use the shared 50-byte control reserve.
        assertEquals(EnqueueResult.Admitted, linkB.enqueue("P2", "B-ctrl", 50L, OutboundTrafficClass.CONTROL_OR_ACK))

        assertEquals(1, linkACapacity.snapshot().totalUsed)
        assertEquals(2, linkBCapacity.snapshot().totalUsed)
        assertEquals(200L, sharedBudget.snapshot().totalBytesUsed)

        drainAndRelease(linkA)
        assertEquals(0, linkACapacity.snapshot().totalUsed)
        assertEquals(80L, sharedBudget.snapshot().totalBytesUsed)

        drainAndRelease(linkB)
        assertEquals(0, linkBCapacity.snapshot().totalUsed)
        assertEquals(0L, sharedBudget.snapshot().totalBytesUsed)
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentProducersWithSingleConsumerReturnAccountingToZero() {
        repeat(15) {
            val linkCapacity = LinkFrameCapacity.withDefaultLimits()
            val nodeBudget = NodeByteBudget(maxTotalBytes = 4_096L, reservedControlBytes = 512L)
            val scheduler = OutboundLinkScheduler<Int, Int>(linkCapacity, nodeBudget)

            val producerCount = 8
            val attemptsPerProducer = 40
            val rolePicker = AtomicInt(0)
            val finishedProducers = AtomicInt(0)
            val admittedCount = AtomicInt(0)
            val consumedCount = AtomicInt(0)

            runConcurrently(workerCount = producerCount + 1) {
                val role = rolePicker.fetchAndAdd(1)
                if (role == 0) {
                    // Single writer consuming frames while producers are active.
                    while (finishedProducers.load() < producerCount || scheduler.queuedCount() > 0) {
                        val frame = scheduler.pollNext()
                        if (frame != null) {
                            val linkSnap = linkCapacity.snapshot()
                            val byteSnap = nodeBudget.snapshot()
                            assertTrue(linkSnap.dataUsed <= linkCapacity.maxDataFrames)
                            assertTrue(linkSnap.totalUsed <= linkCapacity.maxTotalFrames)
                            assertTrue(byteSnap.dataBytesUsed <= nodeBudget.maxDataBytes)
                            assertTrue(byteSnap.totalBytesUsed <= nodeBudget.maxTotalBytes)
                            assertTrue(frame.release())
                            assertFalse(frame.release())
                            assertTrue(consumedCount.fetchAndAdd(1) >= 0)
                        }
                    }
                } else {
                    val sourceId = role % 4
                    repeat(attemptsPerProducer) { seq ->
                        val trafficClass = if (seq % 5 == 0) {
                            OutboundTrafficClass.CONTROL_OR_ACK
                        } else {
                            OutboundTrafficClass.DATA
                        }
                        val result = scheduler.enqueue(sourceId, seq, 128L, trafficClass)
                        if (result == EnqueueResult.Admitted) {
                            assertTrue(admittedCount.fetchAndAdd(1) >= 0)
                        }
                    }
                    assertTrue(finishedProducers.fetchAndAdd(1) < producerCount)
                }
            }

            assertEquals(admittedCount.load(), consumedCount.load())
            assertEquals(0, scheduler.queuedCount())
            assertNull(scheduler.pollNext())

            val finalLink = linkCapacity.snapshot()
            assertEquals(0, finalLink.dataUsed)
            assertEquals(0, finalLink.controlUsed)
            assertEquals(0, finalLink.totalUsed)

            val finalBudget = nodeBudget.snapshot()
            assertEquals(0L, finalBudget.dataBytesUsed)
            assertEquals(0L, finalBudget.controlBytesUsed)
            assertEquals(0L, finalBudget.totalBytesUsed)
        }
    }

    @Test
    fun sourceHashCodeFailureDuringLookupReleasesReservationsAndPreservesState() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<Any, String>(linkCapacity, nodeBudget)

        // Seed existing queued traffic so we verify prior state is preserved, not just zero.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 100L, OutboundTrafficClass.DATA))
        val badKey = ThrowOnHashCodeKey(throwOnCall = 1)

        val error = assertFailsWith<IllegalStateException> {
            scheduler.enqueue(badKey, "bad", 200L, OutboundTrafficClass.DATA)
        }
        assertEquals("hashCode failed on call 1", error.message)
        assertEquals(1, scheduler.queuedCount())
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(1, linkCapacity.snapshot().dataUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        // Scheduler stays usable afterward.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B1", 50L, OutboundTrafficClass.CONTROL_OR_ACK))
        assertEquals(listOf("A1", "B1"), drainAndRelease(scheduler))
        assertEquals(0, scheduler.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun mapInsertionFailureAfterRingAppendRollsBackWithoutLeakingOrLeavingGhostSource() {
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<Any, String>(linkCapacity, nodeBudget)

        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("A", "A1", 100L, OutboundTrafficClass.DATA))
        // Call 1 succeeds during sourceQueues[source] lookup; call 2 throws during
        // sourceQueues[source] = newQueue after activeSources.addLast(source) has already run.
        val badKey = ThrowOnHashCodeKey(throwOnCall = 2)

        val error = assertFailsWith<IllegalStateException> {
            scheduler.enqueue(badKey, "bad", 250L, OutboundTrafficClass.CONTROL_OR_ACK)
        }
        assertEquals("hashCode failed on call 2", error.message)
        assertEquals(1, scheduler.queuedCount())
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(1, linkCapacity.snapshot().dataUsed)
        assertEquals(0, linkCapacity.snapshot().controlUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        // Scheduler remains usable and activeSources has no dangling badKey entry.
        assertEquals(EnqueueResult.Admitted, scheduler.enqueue("B", "B1", 75L, OutboundTrafficClass.DATA))
        assertEquals(listOf("A1", "B1"), drainAndRelease(scheduler))
        assertNull(scheduler.pollNext())
        assertEquals(0, scheduler.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    private class ThrowOnHashCodeKey(private val throwOnCall: Int) {
        private var calls = 0

        override fun hashCode(): Int {
            calls++
            if (calls == throwOnCall) {
                throw IllegalStateException("hashCode failed on call $calls")
            }
            return 42
        }

        override fun equals(other: Any?): Boolean = this === other
    }

    private fun <S : Any, T> drainAndRelease(scheduler: OutboundLinkScheduler<S, T>): List<T> {
        val items = mutableListOf<T>()
        while (true) {
            val frame = scheduler.pollNext() ?: break
            items.add(frame.payload)
            assertTrue(frame.release())
        }
        return items
    }
}
