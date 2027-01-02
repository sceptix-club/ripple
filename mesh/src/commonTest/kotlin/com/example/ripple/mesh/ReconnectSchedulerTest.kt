package com.example.ripple.mesh

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ReconnectSchedulerTest {
    @Test
    fun doublesFromOneToThirtySecondsAndCapsAtMax() {
        // jitter = 1.0 yields exact un-jittered ceiling: 1s, 2s, 4s, 8s, 16s, 30s, 30s.
        val scheduler = ReconnectScheduler(jitterProvider = { 1.0 })
        val expectedDelays = listOf(1_000L, 2_000L, 4_000L, 8_000L, 16_000L, 30_000L, 30_000L)

        var now = 0L
        for (expectedDelay in expectedDelays) {
            val retryAt = scheduler.scheduleNext(now)
            assertEquals(now + expectedDelay, retryAt)
            assertFalse(scheduler.isDue(retryAt!! - 1L))
            assertTrue(scheduler.isDue(retryAt))
            scheduler.markAttemptStarted()
            assertFalse(scheduler.isDue(retryAt))
            now = retryAt
        }

        // Successful connection resets backoff back to 1 second.
        scheduler.markConnected()
        assertEquals(0, scheduler.attemptCount)
        assertEquals(now + 1_000L, scheduler.scheduleNext(now))
    }

    @Test
    fun appliesBoundedEqualJitterAndHandlesExtremeValues() {
        var jitter = 0.0
        val scheduler = ReconnectScheduler(jitterProvider = { jitter })

        // Attempt 1 base 1_000 -> [500, 1_000]
        assertEquals(500L, scheduler.scheduleNext(0L))
        // Attempt 2 base 2_000, jitter 0.5 -> 1_500
        jitter = 0.5
        assertEquals(1_500L, scheduler.scheduleNext(0L))
        // Attempt 3 base 4_000, out-of-range jitter clamped to [0, 1]
        jitter = -5.0
        assertEquals(2_000L, scheduler.scheduleNext(0L))
        jitter = 9.0
        assertEquals(8_000L, scheduler.scheduleNext(0L))
        // NaN defaults to midpoint (0.5): base 16_000 -> 12_000
        jitter = Double.NaN
        assertEquals(12_000L, scheduler.scheduleNext(0L))

        // Overflowing timestamp saturates cleanly at Long.MAX_VALUE.
        assertEquals(Long.MAX_VALUE, scheduler.scheduleNext(Long.MAX_VALUE - 5L))
    }

    @Test
    fun stopsOnTerminalReasonsUntilExplicitReset() {
        for (reason in ReconnectStopReason.entries) {
            val scheduler = ReconnectScheduler(jitterProvider = { 1.0 })
            assertEquals(1_000L, scheduler.scheduleNext(0L))

            scheduler.stop(reason)
            assertTrue(scheduler.isStopped)
            assertEquals(reason, scheduler.stopReason)
            assertNull(scheduler.nextRetryAtMillis)
            assertFalse(scheduler.isDue(100_000L))
            assertNull(scheduler.scheduleNext(100_000L))

            // markConnected() must not accidentally undo a stop reason.
            scheduler.markConnected()
            assertTrue(scheduler.isStopped)
            assertNull(scheduler.scheduleNext(100_000L))

            // Explicit reset re-enables scheduling from 1 second.
            scheduler.reset()
            assertFalse(scheduler.isStopped)
            assertNull(scheduler.stopReason)
            assertEquals(1_000L, scheduler.scheduleNext(0L))
        }
    }

    @Test
    fun rejectsInvalidConfiguration() {
        assertFailsWith<IllegalArgumentException> {
            ReconnectScheduler(initialDelayMillis = 0L)
        }
        assertFailsWith<IllegalArgumentException> {
            ReconnectScheduler(initialDelayMillis = 5_000L, maxDelayMillis = 4_999L)
        }
    }
}
