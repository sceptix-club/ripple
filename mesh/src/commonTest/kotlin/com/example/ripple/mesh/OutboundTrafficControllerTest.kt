package com.example.ripple.mesh

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

class OutboundTrafficControllerTest {
    private class FakeClock(var nowNanos: Long = 0L) : MonotonicClock {
        override fun nowNanos(): Long = nowNanos
    }

    @Test
    fun capacityFailureDefersLocalDropsRelayCountsDropsAndDoesNotConsumeTokens() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity(maxTotalFrames = 2, reservedControlFrames = 1)
        val nodeBudget = NodeByteBudget(maxTotalBytes = 500L, reservedControlBytes = 100L)
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter(refillRatePerSecond = 8L, burstCapacity = 1, clock = clock),
            relayLimiterFactory = { TokenBucketRateLimiter(refillRatePerSecond = 16L, burstCapacity = 1, clock = clock) },
        )

        // Fill the single data slot with a local frame.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("local", "L1", 100L, OutboundTrafficKind.LOCAL_DATA),
        )

        // While link data capacity is full:
        // - local send is deferred (not counted as relay drop)
        // - relay send is dropped and counted in diagnostics
        // - relay token MUST remain unconsumed
        assertEquals(
            AdmissionResult.Deferred(DeferReason.LINK_FULL),
            controller.submit("local", "L2", 100L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.LINK_FULL),
            controller.submit("origin-1", "R1", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        // Free the data slot -> n1's single relay token must still be available!
        assertNotNull(controller.pollNext()).release()
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("origin-1", "R2", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        // With capacity free again, the next relay from n1 hits rate limit (token exhausted),
        // releases its temporary slot/byte reservations cleanly, and increments relayDrops.
        assertNotNull(controller.pollNext()).release()
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-1", "R3", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)

        // Same no-token-charge guarantee on NODE_BUDGET_FULL for PING.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ctrl", "C1", 500L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        // All 500 bytes are now used by C1.
        assertEquals(
            AdmissionResult.Dropped(DropReason.NODE_BUDGET_FULL),
            controller.submit("ping", "P1", 10L, OutboundTrafficKind.PING),
        )
        assertEquals(
            AdmissionResult.Deferred(DeferReason.NODE_BUDGET_FULL),
            controller.submit("ctrl", "C2", 10L, OutboundTrafficKind.CONTROL_OR_ACK),
        )
        // PING drops do not increment relayDrops.
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // Drain R2 and C1 -> PING's single token must still be available!
        drainAndRelease(controller)
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ping", "P2", 10L, OutboundTrafficKind.PING),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("ping", "P3", 10L, OutboundTrafficKind.PING),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        drainAndRelease(controller)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun relayLimitsAreIsolatedPerNeighbourAndSeparateFromPingLimit() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity(maxTotalFrames = 128, reservedControlFrames = 16)
        val nodeBudget = NodeByteBudget(maxTotalBytes = 100_000L, reservedControlBytes = 10_000L)
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter.forPing(clock),
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )

        // Exhaust neighbour A's relay burst (32).
        repeat(32) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("origin-$idx", "A-$idx", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-x", "A-over", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(1L, diagnostics.snapshot().relayDrops)

        // Neighbour B still has its own independent 32-frame relay burst.
        repeat(32) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("origin-$idx", "B-$idx", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerB"),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-y", "B-over", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerB"),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // PING still has its own independent 8-frame burst.
        repeat(8) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("ping", "P-$idx", 10L, OutboundTrafficKind.PING),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("ping", "P-over", 10L, OutboundTrafficKind.PING),
        )
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // Control/ACK frames other than PING are not rate-limited by PING or relay buckets.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ack", "ACK-1", 10L, OutboundTrafficKind.CONTROL_OR_ACK),
        )

        // Advance 1 second: peerA gets 16 relay tokens, PING gets 8 tokens.
        clock.nowNanos += 1_000_000_000L
        repeat(16) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("origin-r-$idx", "AR-$idx", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-r-x", "AR-over", 10L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(3L, diagnostics.snapshot().relayDrops)

        repeat(8) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("ping", "PR-$idx", 10L, OutboundTrafficKind.PING),
            )
        }
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("ping", "PR-over", 10L, OutboundTrafficKind.PING),
        )

        drainAndRelease(controller)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun reservedControlCapacityAndDiagnosticsPeaksUpdateOnAdmission() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter.forPing(clock),
            relayLimiterFactory = { TokenBucketRateLimiter.forRelay(clock) },
        )

        // Fill all 28 data slots with local data.
        repeat(28) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("local", "L-$idx", 100L, OutboundTrafficKind.LOCAL_DATA),
            )
        }
        assertEquals(
            AdmissionResult.Deferred(DeferReason.LINK_FULL),
            controller.submit("local", "L-over", 100L, OutboundTrafficKind.LOCAL_DATA),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.LINK_FULL),
            controller.submit("relay", "R-over", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )

        // All 4 reserved control/ACK slots remain available for PING and CONTROL_OR_ACK.
        repeat(2) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("ping", "P-$idx", 50L, OutboundTrafficKind.PING),
            )
        }
        repeat(2) { idx ->
            assertEquals(
                AdmissionResult.Admitted,
                controller.submit("ack", "A-$idx", 150L, OutboundTrafficKind.CONTROL_OR_ACK),
            )
        }

        // Poll one frame (stays in flight until released): queued becomes 31, outstanding stays 32.
        val inFlight = assertNotNull(controller.pollNext())
        assertEquals(31, controller.queuedCount())
        assertEquals(32, linkCapacity.snapshot().totalUsed)

        val snap = diagnostics.snapshot()
        assertEquals(1L, snap.relayDrops)
        assertEquals(32, snap.peakQueuedFrames)
        assertEquals(32, snap.peakOutstandingFrames)
        assertEquals(3_200L, snap.peakOutstandingBytes)

        assertTrue(inFlight.release())
        drainAndRelease(controller)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun invalidByteSizeThrowsWithoutConsumingTokensOrRecordingDrops() {
        val clock = FakeClock()
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController<String, String>(
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter(refillRatePerSecond = 8L, burstCapacity = 1, clock = clock),
            relayLimiterFactory = { TokenBucketRateLimiter(refillRatePerSecond = 16L, burstCapacity = 1, clock = clock) },
        )

        assertFailsWith<IllegalArgumentException> {
            controller.submit("n1", "bad", 0L, OutboundTrafficKind.RELAY_DATA)
        }
        assertFailsWith<IllegalArgumentException> {
            controller.submit("ping", "bad", -5L, OutboundTrafficKind.PING)
        }
        assertEquals(0L, diagnostics.snapshot().relayDrops)
        assertEquals(0, controller.queuedCount())

        // Both single-token buckets remain intact.
        assertEquals(AdmissionResult.Admitted, controller.submit("n1", "R1", 10L, OutboundTrafficKind.RELAY_DATA))
        assertEquals(AdmissionResult.Admitted, controller.submit("ping", "P1", 10L, OutboundTrafficKind.PING))
        drainAndRelease(controller)
    }

    @Test
    fun queueLookupAndInsertionFailuresDoNotConsumeRelayOrPingTokens() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<Any, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter(refillRatePerSecond = 8L, burstCapacity = 1, clock = clock),
            relayLimiterFactory = { TokenBucketRateLimiter(refillRatePerSecond = 16L, burstCapacity = 1, clock = clock) },
        )

        // Lookup failure (hashCode call 1) on a RELAY_DATA submission must preserve n1's single relay token.
        val lookupFailure = assertFailsWith<IllegalStateException> {
            controller.submit(
                source = ThrowOnHashCodeKey(throwOnCall = 1),
                payload = "R-fail",
                byteSize = 100L,
                kind = OutboundTrafficKind.RELAY_DATA,
                neighbour = "n1",
            )
        }
        assertEquals("hashCode failed on call 1", lookupFailure.message)
        assertEquals(0, controller.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
        assertEquals(0L, diagnostics.snapshot().relayDrops)

        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ok-source", "R-ok", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )

        // Map put failure (hashCode call 2, after activeSources.addLast) on PING must preserve the single PING token.
        val putFailure = assertFailsWith<IllegalStateException> {
            controller.submit(
                source = ThrowOnHashCodeKey(throwOnCall = 2),
                payload = "P-fail",
                byteSize = 50L,
                kind = OutboundTrafficKind.PING,
            )
        }
        assertEquals("hashCode failed on call 2", putFailure.message)
        assertEquals(1, controller.queuedCount())
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)
        assertEquals(0L, diagnostics.snapshot().relayDrops)

        // Single PING token must still be available, and ring must contain no ghost entry.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ping-ok", "P-ok", 50L, OutboundTrafficKind.PING),
        )
        assertEquals("R-ok", assertNotNull(controller.pollNext()).also { assertTrue(it.release()) }.payload)
        assertEquals("P-ok", assertNotNull(controller.pollNext()).also { assertTrue(it.release()) }.payload)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun rateLimitRejectionRollsBackNewAndExistingSourceEntriesCleanly() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter.forPing(clock),
            relayLimiterFactory = { TokenBucketRateLimiter(refillRatePerSecond = 16L, burstCapacity = 1, clock = clock) },
        )

        // Exhaust n1's single relay token on an existing source.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("src-existing", "R1", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )
        // Rate-limit rejection on an existing source must roll back only R2 and leave R1 intact.
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("src-existing", "R2", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )
        // Rate-limit rejection on a brand-new source must remove the temporary map/ring entry cleanly.
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("src-new", "R3", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "n1"),
        )

        assertEquals(2L, diagnostics.snapshot().relayDrops)
        assertEquals(1, controller.queuedCount())
        assertEquals(1, linkCapacity.snapshot().totalUsed)
        assertEquals(100L, nodeBudget.snapshot().totalBytesUsed)

        // Only R1 is drained (no ghost entry for src-new).
        assertEquals("R1", assertNotNull(controller.pollNext()).also { assertTrue(it.release()) }.payload)
        assertEquals(null, controller.pollNext())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun throwingRateLimitClockRollsBackQueueRingAndReservations() {
        var shouldThrow = false
        val flakyClock = MonotonicClock {
            if (shouldThrow) {
                throw IllegalStateException("clock read failed")
            }
            0L
        }
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter(refillRatePerSecond = 8L, burstCapacity = 1, clock = flakyClock),
        )

        shouldThrow = true
        val error = assertFailsWith<IllegalStateException> {
            controller.submit("ping-src", "P1", 64L, OutboundTrafficKind.PING)
        }
        assertEquals("clock read failed", error.message)
        assertEquals(0, controller.queuedCount())
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
        assertEquals(0L, diagnostics.snapshot().relayDrops)

        // Once the clock recovers, the single PING token and scheduler remain usable.
        shouldThrow = false
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("ping-src", "P2", 64L, OutboundTrafficKind.PING),
        )
        drainAndRelease(controller)
        assertEquals(0, linkCapacity.snapshot().totalUsed)
        assertEquals(0L, nodeBudget.snapshot().totalBytesUsed)
    }

    @Test
    fun removeNeighbourLimiterEvictsOnlyTargetAndRecreatesFreshBucketOnReconnect() {
        val clock = FakeClock()
        val linkCapacity = LinkFrameCapacity.withDefaultLimits()
        val nodeBudget = NodeByteBudget.withDefaultLimits()
        val scheduler = OutboundLinkScheduler<String, String>(linkCapacity, nodeBudget)
        val diagnostics = MeshDiagnostics()
        var createdLimiters = 0
        val controller = OutboundTrafficController(
            linkCapacity = linkCapacity,
            nodeBudget = nodeBudget,
            scheduler = scheduler,
            diagnostics = diagnostics,
            pingLimiter = TokenBucketRateLimiter.forPing(clock),
            relayLimiterFactory = {
                createdLimiters++
                TokenBucketRateLimiter(refillRatePerSecond = 16L, burstCapacity = 1, clock = clock)
            },
        )

        // Unknown neighbour returns false and does not create a limiter.
        assertEquals(false, controller.removeNeighbourLimiter("unknown"))
        assertEquals(0, createdLimiters)

        // Exhaust both peerA and peerB (burst = 1 each).
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("origin-a", "A1", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-a", "A2", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("origin-b", "B1", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerB"),
        )
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-b", "B2", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerB"),
        )
        assertEquals(2, createdLimiters)
        assertEquals(2L, diagnostics.snapshot().relayDrops)

        // Removing peerA returns true once, then false on repeat removal.
        assertEquals(true, controller.removeNeighbourLimiter("peerA"))
        assertEquals(false, controller.removeNeighbourLimiter("peerA"))

        // peerB remains exhausted (targeted eviction did not affect it).
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-b", "B3", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerB"),
        )
        assertEquals(3L, diagnostics.snapshot().relayDrops)

        // Reconnecting peerA gets a fresh limiter from relayLimiterFactory without waiting for refill.
        assertEquals(
            AdmissionResult.Admitted,
            controller.submit("origin-a", "A3", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(3, createdLimiters)
        assertEquals(
            AdmissionResult.Dropped(DropReason.RATE_LIMITED),
            controller.submit("origin-a", "A4", 100L, OutboundTrafficKind.RELAY_DATA, neighbour = "peerA"),
        )
        assertEquals(4L, diagnostics.snapshot().relayDrops)

        drainAndRelease(controller)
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

    private fun <S : Any, T> drainAndRelease(controller: OutboundTrafficController<S, T>) {
        while (true) {
            val frame = controller.pollNext() ?: break
            assertTrue(frame.release())
        }
    }
}
