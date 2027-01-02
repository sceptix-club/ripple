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

class LinkFrameCapacityTest {
    @Test
    fun dataCapacityStopsAt28WhileFourSlotsRemainReservedForControl() {
        val capacity = LinkFrameCapacity.withDefaultLimits()
        assertEquals(32, capacity.maxTotalFrames)
        assertEquals(4, capacity.reservedControlFrames)
        assertEquals(28, capacity.maxDataFrames)

        val dataReservations = List(28) {
            assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        }
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))

        val midSnapshot = capacity.snapshot()
        assertEquals(28, midSnapshot.dataUsed)
        assertEquals(0, midSnapshot.controlUsed)
        assertEquals(28, midSnapshot.totalUsed)
        assertEquals(4, midSnapshot.remainingTotal)
        assertEquals(0, midSnapshot.remainingData)

        val controlReservations = List(4) {
            assertNotNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        }
        assertNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))

        val fullSnapshot = capacity.snapshot()
        assertEquals(28, fullSnapshot.dataUsed)
        assertEquals(4, fullSnapshot.controlUsed)
        assertEquals(32, fullSnapshot.totalUsed)
        assertEquals(0, fullSnapshot.remainingTotal)

        dataReservations.forEach { assertTrue(it.release()) }
        controlReservations.forEach { assertTrue(it.release()) }

        val cleared = capacity.snapshot()
        assertEquals(0, cleared.dataUsed)
        assertEquals(0, cleared.controlUsed)
        assertEquals(0, cleared.totalUsed)
        assertEquals(32, cleared.remainingTotal)
        assertEquals(28, cleared.remainingData)
    }

    @Test
    fun controlTrafficCanUseFullCapacityAndTotalNeverExceeds32() {
        val capacity = LinkFrameCapacity.withDefaultLimits()
        val controlReservations = List(32) {
            assertNotNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        }
        assertNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        assertEquals(32, capacity.snapshot().totalUsed)

        // Release one control slot; since total is 31 and dataUsed is 0 (< 28),
        // data can now claim the freed shared slot.
        assertTrue(controlReservations.first().release())
        val data = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        assertEquals(32, capacity.snapshot().totalUsed)
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))

        assertTrue(data.release())
        controlReservations.drop(1).forEach { assertTrue(it.release()) }
        assertEquals(0, capacity.snapshot().totalUsed)
    }

    @Test
    fun releasingCapacityPermitsLaterAdmissionAndPreventsDoubleRelease() {
        val capacity = LinkFrameCapacity(maxTotalFrames = 3, reservedControlFrames = 1)
        val d1 = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        val d2 = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))

        val c1 = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))

        assertTrue(d1.release())
        assertTrue(d1.isReleased)
        assertFalse(d1.release())

        val d3 = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        // Repeated double-release of d1 must not free d2 or d3.
        assertFalse(d1.release())
        assertEquals(2, capacity.snapshot().dataUsed)
        assertEquals(1, capacity.snapshot().controlUsed)
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))

        // AutoCloseable close() behaves identically to release().
        d2.close()
        assertTrue(d2.isReleased)
        assertFalse(d2.release())

        assertTrue(d3.release())
        assertTrue(c1.release())
        assertEquals(0, capacity.snapshot().totalUsed)
    }

    @Test
    fun controlOccupyingReservedSlotsLeavesAll28DataSlotsAvailable() {
        val capacity = LinkFrameCapacity.withDefaultLimits()
        val controls = List(4) {
            assertNotNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        }
        val datas = List(28) {
            assertNotNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        }
        assertNull(capacity.tryAcquire(OutboundTrafficClass.DATA))
        assertNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertEquals(32, capacity.snapshot().totalUsed)

        datas.forEach { assertTrue(it.release()) }
        controls.forEach { assertTrue(it.release()) }
        assertEquals(0, capacity.snapshot().totalUsed)
    }

    @Test
    fun rejectsInvalidConfiguration() {
        assertFailsWith<IllegalArgumentException> {
            LinkFrameCapacity(maxTotalFrames = 0, reservedControlFrames = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            LinkFrameCapacity(maxTotalFrames = -1, reservedControlFrames = 0)
        }
        assertFailsWith<IllegalArgumentException> {
            LinkFrameCapacity(maxTotalFrames = 10, reservedControlFrames = -1)
        }
        assertFailsWith<IllegalArgumentException> {
            LinkFrameCapacity(maxTotalFrames = 10, reservedControlFrames = 11)
        }
    }

    @Test
    fun zeroReserveAndFullReserveEdgeCasesWork() {
        val noReserve = LinkFrameCapacity(maxTotalFrames = 2, reservedControlFrames = 0)
        val a = assertNotNull(noReserve.tryAcquire(OutboundTrafficClass.DATA))
        val b = assertNotNull(noReserve.tryAcquire(OutboundTrafficClass.DATA))
        assertNull(noReserve.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertTrue(a.release())
        assertTrue(b.release())
        assertEquals(0, noReserve.snapshot().totalUsed)

        val allReserved = LinkFrameCapacity(maxTotalFrames = 2, reservedControlFrames = 2)
        assertNull(allReserved.tryAcquire(OutboundTrafficClass.DATA))
        val c1 = assertNotNull(allReserved.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        val c2 = assertNotNull(allReserved.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(allReserved.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
        assertTrue(c1.release())
        assertTrue(c2.release())
        assertEquals(0, allReserved.snapshot().totalUsed)
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentAdmissionsAndReleasesRespectLimitsAndReturnToZero() {
        repeat(20) {
            val capacity = LinkFrameCapacity.withDefaultLimits()
            val inFlightData = AtomicInt(0)

            runConcurrently(workerCount = 80) {
                val res = capacity.tryAcquire(OutboundTrafficClass.DATA)
                if (res != null) {
                    val active = inFlightData.fetchAndAdd(1) + 1
                    assertTrue(active <= 28)
                    val ignored = inFlightData.fetchAndAdd(-1)
                    assertTrue(ignored >= 1)
                    assertTrue(res.release())
                    assertFalse(res.release())
                }
            }
            assertEquals(0, inFlightData.load())
            assertEquals(0, capacity.snapshot().totalUsed)

            // Simultaneous data & control flood without releasing until after barrier.
            val heldData = AtomicInt(0)
            val heldControl = AtomicInt(0)
            val dataHold = Array<FrameSlotReservation?>(64) { null }
            val controlHold = Array<FrameSlotReservation?>(64) { null }
            val dataIdx = AtomicInt(0)
            val controlIdx = AtomicInt(0)

            runConcurrently(workerCount = 96) {
                val slot = dataIdx.fetchAndAdd(1)
                if (slot < 48) {
                    val res = capacity.tryAcquire(OutboundTrafficClass.DATA)
                    if (res != null) {
                        dataHold[slot] = res
                        assertTrue(heldData.fetchAndAdd(1) < 28)
                    }
                } else {
                    val cSlot = controlIdx.fetchAndAdd(1)
                    val res = capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK)
                    if (res != null) {
                        controlHold[cSlot] = res
                        assertTrue(heldControl.fetchAndAdd(1) < 32)
                    }
                }
            }

            val snapshot = capacity.snapshot()
            assertTrue(snapshot.dataUsed <= 28)
            assertTrue(snapshot.totalUsed <= 32)
            assertEquals(heldData.load(), snapshot.dataUsed)
            assertEquals(heldControl.load(), snapshot.controlUsed)

            dataHold.filterNotNull().forEach { assertTrue(it.release()) }
            controlHold.filterNotNull().forEach { assertTrue(it.release()) }

            val end = capacity.snapshot()
            assertEquals(0, end.dataUsed)
            assertEquals(0, end.controlUsed)
            assertEquals(0, end.totalUsed)

            // Also verify concurrent double-release on the exact same handle frees only once.
            val single = assertNotNull(capacity.tryAcquire(OutboundTrafficClass.CONTROL_OR_ACK))
            val releaseWins = AtomicInt(0)
            runConcurrently(workerCount = 16) {
                if (single.release()) {
                    assertEquals(0, releaseWins.fetchAndAdd(1))
                }
            }
            assertEquals(1, releaseWins.load())
            assertEquals(0, capacity.snapshot().totalUsed)
        }
    }
}
