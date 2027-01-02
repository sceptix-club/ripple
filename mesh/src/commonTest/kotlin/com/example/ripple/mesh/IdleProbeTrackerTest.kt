package com.example.ripple.mesh

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

class IdleProbeTrackerTest {
    @Test
    fun probesEvery20SecondsAndClosesAfterThreeMissedReplies() {
        val tracker = IdleProbeTracker(initialActivityMillis = 0L)

        assertEquals(IdleProbeAction.None, tracker.evaluate(19_999L))
        assertEquals(IdleProbeAction.SendProbe(1), tracker.evaluate(20_000L))
        assertEquals(1, tracker.inFlightProbeId)
        assertEquals(0, tracker.missedReplies)

        assertEquals(IdleProbeAction.None, tracker.evaluate(39_999L))
        assertEquals(IdleProbeAction.SendProbe(2), tracker.evaluate(40_000L))
        assertEquals(2, tracker.inFlightProbeId)
        assertEquals(1, tracker.missedReplies)

        assertEquals(IdleProbeAction.None, tracker.evaluate(59_999L))
        assertEquals(IdleProbeAction.SendProbe(3), tracker.evaluate(60_000L))
        assertEquals(3, tracker.inFlightProbeId)
        assertEquals(2, tracker.missedReplies)

        assertEquals(IdleProbeAction.None, tracker.evaluate(79_999L))
        assertEquals(IdleProbeAction.CloseLink(3), tracker.evaluate(80_000L))
        assertTrue(tracker.isClosed)
        assertNull(tracker.inFlightProbeId)

        // Further evaluations remain no-ops after closing.
        assertEquals(IdleProbeAction.None, tracker.evaluate(200_000L))
    }

    @Test
    fun inboundActivityAndMatchingReplyResetIdleTimerAndMissedReplies() {
        val tracker = IdleProbeTracker(initialActivityMillis = 0L)

        assertEquals(IdleProbeAction.SendProbe(1), tracker.evaluate(20_000L))
        assertEquals(IdleProbeAction.SendProbe(2), tracker.evaluate(40_000L))
        assertEquals(1, tracker.missedReplies)

        // Stale reply for probe 1 must be ignored.
        assertFalse(tracker.onProbeReply(probeId = 1, nowMillis = 45_000L))
        assertEquals(1, tracker.missedReplies)
        assertEquals(2, tracker.inFlightProbeId)

        // Matching reply for probe 2 resets everything.
        assertTrue(tracker.onProbeReply(probeId = 2, nowMillis = 45_000L))
        assertEquals(0, tracker.missedReplies)
        assertNull(tracker.inFlightProbeId)

        assertEquals(IdleProbeAction.None, tracker.evaluate(64_999L))
        assertEquals(IdleProbeAction.SendProbe(3), tracker.evaluate(65_000L))

        // Arbitrary inbound activity also resets idle time and cancels in-flight probe.
        tracker.onInboundActivity(70_000L)
        assertEquals(0, tracker.missedReplies)
        assertNull(tracker.inFlightProbeId)
        assertEquals(IdleProbeAction.None, tracker.evaluate(89_999L))
        assertEquals(IdleProbeAction.SendProbe(4), tracker.evaluate(90_000L))
    }

    @Test
    fun handlesBackwardsClockLongJumpAndInvalidConfiguration() {
        val tracker = IdleProbeTracker(initialActivityMillis = 10_000L)
        assertEquals(IdleProbeAction.None, tracker.evaluate(5_000L))
        tracker.onInboundActivity(2_000L)
        // High-water mark stays at 10_000L, so 29_999L is still shy of 20 s.
        assertEquals(IdleProbeAction.None, tracker.evaluate(29_999L))
        // Even a huge jump sends a probe first rather than closing immediately.
        assertEquals(IdleProbeAction.SendProbe(1), tracker.evaluate(1_000_000L))
        assertFalse(tracker.isClosed)

        assertFailsWith<IllegalArgumentException> {
            IdleProbeTracker(initialActivityMillis = 0L, probeIntervalMillis = 0L)
        }
        assertFailsWith<IllegalArgumentException> {
            IdleProbeTracker(initialActivityMillis = 0L, maxMissedProbes = 0)
        }
    }
}
