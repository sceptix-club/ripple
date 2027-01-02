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

class NodeByteBudgetTest {
    @Test
    fun enforcesOneMiBTotalAnd64KiBControlReserve() {
        val budget = NodeByteBudget.withDefaultLimits()
        assertEquals(ONE_MIB, budget.maxTotalBytes)
        assertEquals(SIXTY_FOUR_KIB, budget.reservedControlBytes)
        assertEquals(DATA_LIMIT, budget.maxDataBytes)

        // Boundary: 1 byte over the data limit is rejected.
        assertNull(budget.tryReserve(DATA_LIMIT + 1L, OutboundTrafficClass.DATA))

        // Exact data limit succeeds; even 1 more byte of data is rejected.
        val data = assertNotNull(budget.tryReserve(DATA_LIMIT, OutboundTrafficClass.DATA))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.DATA))

        val afterData = budget.snapshot()
        assertEquals(DATA_LIMIT, afterData.dataBytesUsed)
        assertEquals(0L, afterData.controlBytesUsed)
        assertEquals(SIXTY_FOUR_KIB, afterData.remainingTotalBytes)
        assertEquals(0L, afterData.remainingDataBytes)

        // Control/ACK can use the entire 64 KiB reserve, but not 1 byte more.
        assertNull(budget.tryReserve(SIXTY_FOUR_KIB + 1L, OutboundTrafficClass.CONTROL_OR_ACK))
        val control = assertNotNull(budget.tryReserve(SIXTY_FOUR_KIB, OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.DATA))

        assertEquals(ONE_MIB, budget.snapshot().totalBytesUsed)
        assertEquals(0L, budget.snapshot().remainingTotalBytes)

        assertTrue(data.release())
        assertTrue(control.release())
        val cleared = budget.snapshot()
        assertEquals(0L, cleared.dataBytesUsed)
        assertEquals(0L, cleared.controlBytesUsed)
        assertEquals(0L, cleared.totalBytesUsed)
    }

    @Test
    fun controlCanUseAllAvailableCapacityAndCombinedUsageNeverExceedsOneMiB() {
        val budget = NodeByteBudget.withDefaultLimits()

        val fullControl = assertNotNull(budget.tryReserve(ONE_MIB, OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.DATA))
        assertEquals(ONE_MIB, budget.snapshot().controlBytesUsed)
        assertTrue(fullControl.release())

        // Mix data and control with control exceeding its 64 KiB reserve.
        val d1 = assertNotNull(budget.tryReserve(500_000L, OutboundTrafficClass.DATA))
        val c1 = assertNotNull(budget.tryReserve(200_000L, OutboundTrafficClass.CONTROL_OR_ACK))
        val remaining = ONE_MIB - 700_000L
        assertEquals(remaining, budget.snapshot().remainingTotalBytes)
        assertEquals(remaining, budget.snapshot().remainingDataBytes)

        assertNull(budget.tryReserve(remaining + 1L, OutboundTrafficClass.DATA))
        val d2 = assertNotNull(budget.tryReserve(remaining, OutboundTrafficClass.DATA))
        assertEquals(ONE_MIB, budget.snapshot().totalBytesUsed)
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.CONTROL_OR_ACK))

        assertTrue(d1.release())
        assertTrue(c1.release())
        assertTrue(d2.release())
        assertEquals(0L, budget.snapshot().totalBytesUsed)
    }

    @Test
    fun controlOccupyingReserveDoesNotShrinkDataLimit() {
        val budget = NodeByteBudget.withDefaultLimits()
        val control = assertNotNull(budget.tryReserve(SIXTY_FOUR_KIB, OutboundTrafficClass.CONTROL_OR_ACK))
        val data = assertNotNull(budget.tryReserve(DATA_LIMIT, OutboundTrafficClass.DATA))
        assertEquals(ONE_MIB, budget.snapshot().totalBytesUsed)
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.DATA))
        assertNull(budget.tryReserve(1L, OutboundTrafficClass.CONTROL_OR_ACK))

        assertTrue(data.release())
        assertTrue(control.release())
        assertEquals(0L, budget.snapshot().totalBytesUsed)
    }

    @Test
    fun rejectsZeroNegativeOversizedAndInvalidConfiguration() {
        val budget = NodeByteBudget.withDefaultLimits()

        assertFailsWith<IllegalArgumentException> {
            budget.tryReserve(0L, OutboundTrafficClass.DATA)
        }
        assertFailsWith<IllegalArgumentException> {
            budget.tryReserve(-1L, OutboundTrafficClass.DATA)
        }
        assertFailsWith<IllegalArgumentException> {
            budget.tryReserve(0L, OutboundTrafficClass.CONTROL_OR_ACK)
        }
        assertFailsWith<IllegalArgumentException> {
            budget.tryReserve(Long.MIN_VALUE, OutboundTrafficClass.CONTROL_OR_ACK)
        }

        // Oversized values (including Long.MAX_VALUE) are rejected cleanly without overflow.
        assertNull(budget.tryReserve(Long.MAX_VALUE, OutboundTrafficClass.DATA))
        assertNull(budget.tryReserve(Long.MAX_VALUE, OutboundTrafficClass.CONTROL_OR_ACK))
        assertNull(budget.tryReserve(ONE_MIB + 1L, OutboundTrafficClass.CONTROL_OR_ACK))

        // Partially filled budget still guards against addition overflow.
        val held = assertNotNull(budget.tryReserve(1L, OutboundTrafficClass.DATA))
        assertNull(budget.tryReserve(Long.MAX_VALUE, OutboundTrafficClass.DATA))
        assertNull(budget.tryReserve(Long.MAX_VALUE, OutboundTrafficClass.CONTROL_OR_ACK))
        assertTrue(held.release())
        assertEquals(0L, budget.snapshot().totalBytesUsed)

        // Invalid constructor arguments.
        assertFailsWith<IllegalArgumentException> {
            NodeByteBudget(maxTotalBytes = 0L, reservedControlBytes = 0L)
        }
        assertFailsWith<IllegalArgumentException> {
            NodeByteBudget(maxTotalBytes = -10L, reservedControlBytes = 0L)
        }
        assertFailsWith<IllegalArgumentException> {
            NodeByteBudget(maxTotalBytes = 100L, reservedControlBytes = -1L)
        }
        assertFailsWith<IllegalArgumentException> {
            NodeByteBudget(maxTotalBytes = 100L, reservedControlBytes = 101L)
        }
    }

    @Test
    fun protectsAgainstDoubleRelease() {
        val budget = NodeByteBudget.withDefaultLimits()
        val first = assertNotNull(budget.tryReserve(600_000L, OutboundTrafficClass.DATA))
        val second = assertNotNull(budget.tryReserve(300_000L, OutboundTrafficClass.DATA))

        assertTrue(first.release())
        assertTrue(first.isReleased)
        assertFalse(first.release())
        assertEquals(300_000L, budget.snapshot().dataBytesUsed)

        // close() delegates to single-use release().
        first.close()
        assertEquals(300_000L, budget.snapshot().dataBytesUsed)

        // Only 683,040 bytes remain available for data (983,040 - 300,000).
        assertNull(budget.tryReserve(DATA_LIMIT - 300_000L + 1L, OutboundTrafficClass.DATA))
        val third = assertNotNull(budget.tryReserve(DATA_LIMIT - 300_000L, OutboundTrafficClass.DATA))

        second.close()
        assertFalse(second.release())
        assertTrue(third.release())
        assertEquals(0L, budget.snapshot().totalBytesUsed)
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentReservationsAndReleasesStayWithinLimitsAndReturnToZero() {
        repeat(20) {
            val budget = NodeByteBudget.withDefaultLimits()
            val chunkSize = 16_384L // 16 KiB: 60 data chunks = 960 KiB, 64 total chunks = 1 MiB.
            val dataHold = Array<ByteBudgetReservation?>(80) { null }
            val controlHold = Array<ByteBudgetReservation?>(80) { null }
            val workerIdx = AtomicInt(0)
            val controlIdx = AtomicInt(0)
            val dataCount = AtomicInt(0)
            val controlCount = AtomicInt(0)

            runConcurrently(workerCount = 128) {
                val i = workerIdx.fetchAndAdd(1)
                if (i < 72) {
                    val res = budget.tryReserve(chunkSize, OutboundTrafficClass.DATA)
                    if (res != null) {
                        dataHold[i] = res
                        assertTrue(dataCount.fetchAndAdd(1) < 60)
                    }
                } else {
                    val c = controlIdx.fetchAndAdd(1)
                    val res = budget.tryReserve(chunkSize, OutboundTrafficClass.CONTROL_OR_ACK)
                    if (res != null) {
                        controlHold[c] = res
                        assertTrue(controlCount.fetchAndAdd(1) < 64)
                    }
                }
            }

            val snapshot = budget.snapshot()
            assertTrue(snapshot.dataBytesUsed <= DATA_LIMIT)
            assertTrue(snapshot.totalBytesUsed <= ONE_MIB)
            assertEquals(dataCount.load() * chunkSize, snapshot.dataBytesUsed)
            assertEquals(controlCount.load() * chunkSize, snapshot.controlBytesUsed)

            dataHold.filterNotNull().forEach { assertTrue(it.release()) }
            controlHold.filterNotNull().forEach { assertTrue(it.release()) }

            val cleared = budget.snapshot()
            assertEquals(0L, cleared.dataBytesUsed)
            assertEquals(0L, cleared.controlBytesUsed)
            assertEquals(0L, cleared.totalBytesUsed)

            // Concurrent double-release on the exact same handle frees bytes once.
            val single = assertNotNull(budget.tryReserve(65_536L, OutboundTrafficClass.CONTROL_OR_ACK))
            val releaseWins = AtomicInt(0)
            runConcurrently(workerCount = 16) {
                if (single.release()) {
                    assertEquals(0, releaseWins.fetchAndAdd(1))
                }
            }
            assertEquals(1, releaseWins.load())
            assertEquals(0L, budget.snapshot().totalBytesUsed)
        }
    }

    private companion object {
        const val ONE_MIB: Long = 1_048_576L
        const val SIXTY_FOUR_KIB: Long = 65_536L
        const val DATA_LIMIT: Long = ONE_MIB - SIXTY_FOUR_KIB
    }
}
