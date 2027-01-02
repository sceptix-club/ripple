package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class TokenBucketRateLimiterTest {
    private class FakeClock(var nowNanos: Long = 0L) : MonotonicClock {
        override fun nowNanos(): Long = nowNanos

        fun advanceNanos(delta: Long) {
            nowNanos += delta
        }
    }

    @Test
    fun initialBurstMatchesConfiguredAndSpecLimits() {
        val relay = TokenBucketRateLimiter.forRelay(FakeClock())
        assertEquals(16L, relay.refillRatePerSecond)
        assertEquals(32, relay.burstCapacity)
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        val ping = TokenBucketRateLimiter.forPing(FakeClock())
        assertEquals(8L, ping.refillRatePerSecond)
        assertEquals(8, ping.burstCapacity)
        repeat(8) { assertTrue(ping.tryAcquire()) }
        assertFalse(ping.tryAcquire())

        val custom = TokenBucketRateLimiter(refillRatePerSecond = 5L, burstCapacity = 3, clock = FakeClock())
        repeat(3) { assertTrue(custom.tryAcquire()) }
        assertFalse(custom.tryAcquire())
    }

    @Test
    fun rejectsAdmissionsRepeatedlyWhileExhausted() {
        val clock = FakeClock(nowNanos = 1_000L)
        val limiter = TokenBucketRateLimiter(refillRatePerSecond = 4L, burstCapacity = 2, clock = clock)

        assertTrue(limiter.tryAcquire())
        assertTrue(limiter.tryAcquire())
        repeat(10) {
            assertFalse(limiter.tryAcquire())
        }
    }

    @Test
    fun refillsExactTokensAfterKnownIntervals() {
        val clock = FakeClock()
        val relay = TokenBucketRateLimiter.forRelay(clock)
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        // 16 frames/sec -> 62,500,000 ns per frame.
        clock.advanceNanos(62_499_999L)
        assertFalse(relay.tryAcquire())
        clock.advanceNanos(1L)
        assertTrue(relay.tryAcquire())
        assertFalse(relay.tryAcquire())

        // One full second restores 16 frames.
        clock.advanceNanos(ONE_SECOND_NANOS)
        repeat(16) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        val pingClock = FakeClock()
        val ping = TokenBucketRateLimiter.forPing(pingClock)
        repeat(8) { assertTrue(ping.tryAcquire()) }
        assertFalse(ping.tryAcquire())

        // 8 PINGs/sec -> 125,000,000 ns per PING.
        pingClock.advanceNanos(124_999_999L)
        assertFalse(ping.tryAcquire())
        pingClock.advanceNanos(1L)
        assertTrue(ping.tryAcquire())
        assertFalse(ping.tryAcquire())
    }

    @Test
    fun partialRefillsAccumulateAcrossRepeatedAdmissionsWithoutDrift() {
        val clock = FakeClock()
        val limiter = TokenBucketRateLimiter(refillRatePerSecond = 3L, burstCapacity = 5, clock = clock)
        repeat(5) { assertTrue(limiter.tryAcquire()) }
        assertFalse(limiter.tryAcquire())

        // Advance in 1 ms steps: 1,000 steps must yield exactly 3 tokens with no floating-point loss.
        var admitted = 0
        repeat(1_000) {
            clock.advanceNanos(1_000_000L)
            if (limiter.tryAcquire()) {
                admitted++
            }
        }
        assertEquals(3, admitted)
        assertFalse(limiter.tryAcquire())

        // Interleave partial refill with a rejected attempt, then finish the token.
        val relayClock = FakeClock()
        val relay = TokenBucketRateLimiter.forRelay(relayClock)
        repeat(32) { assertTrue(relay.tryAcquire()) }

        relayClock.advanceNanos(30_000_000L)
        assertFalse(relay.tryAcquire())
        relayClock.advanceNanos(32_500_000L)
        assertTrue(relay.tryAcquire())
        assertFalse(relay.tryAcquire())

        // Fractional credit left after an admission (70 ms - 62.5 ms = 7.5 ms) carries over.
        relayClock.advanceNanos(70_000_000L)
        assertTrue(relay.tryAcquire())
        assertFalse(relay.tryAcquire())
        relayClock.advanceNanos(55_000_000L)
        assertTrue(relay.tryAcquire())
        assertFalse(relay.tryAcquire())
    }

    @Test
    fun burstCapacityIsNeverExceeded() {
        val clock = FakeClock()
        val relay = TokenBucketRateLimiter.forRelay(clock)

        // Idle for a full hour before any admission.
        clock.advanceNanos(3_600L * ONE_SECOND_NANOS)
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        // Exhaust, then idle for a full day.
        clock.advanceNanos(86_400L * ONE_SECOND_NANOS)
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())
    }

    @Test
    fun rejectsZeroAndNegativeConfiguration() {
        val clock = FakeClock()

        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = 0L, burstCapacity = 10, clock = clock)
        }
        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = -1L, burstCapacity = 10, clock = clock)
        }
        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = Long.MIN_VALUE, burstCapacity = 10, clock = clock)
        }
        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = 10L, burstCapacity = 0, clock = clock)
        }
        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = 10L, burstCapacity = -5, clock = clock)
        }
        assertFailsWith<IllegalArgumentException> {
            TokenBucketRateLimiter(refillRatePerSecond = 10L, burstCapacity = Int.MIN_VALUE, clock = clock)
        }
    }

    @Test
    fun backwardsClockJumpsNeverCreateExtraTokensOrRewindWatermark() {
        val clock = FakeClock(nowNanos = 0L)
        val relay = TokenBucketRateLimiter.forRelay(clock)
        repeat(32) { assertTrue(relay.tryAcquire()) }

        // Advance 1 s and consume the 16 refilled tokens; watermark is now 1 s.
        clock.nowNanos = ONE_SECOND_NANOS
        repeat(16) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        // Jump backwards, then move forward while staying below the 1 s watermark.
        clock.nowNanos = 500_000_000L
        assertFalse(relay.tryAcquire())
        clock.nowNanos = 800_000_000L
        assertFalse(relay.tryAcquire())
        clock.nowNanos = 1_000_000_000L
        assertFalse(relay.tryAcquire())

        // Only time strictly beyond the 1 s watermark earns new tokens.
        clock.nowNanos = ONE_SECOND_NANOS + 62_500_000L
        assertTrue(relay.tryAcquire())
        assertFalse(relay.tryAcquire())
    }

    @Test
    fun handlesNegativeTimestampsAndOverflowingClockJumps() {
        val negativeClock = FakeClock(nowNanos = -10L * ONE_SECOND_NANOS)
        val ping = TokenBucketRateLimiter.forPing(negativeClock)
        repeat(8) { assertTrue(ping.tryAcquire()) }
        assertFalse(ping.tryAcquire())

        negativeClock.advanceNanos(125_000_000L)
        assertTrue(ping.tryAcquire())
        assertFalse(ping.tryAcquire())

        // Jump from Long.MIN_VALUE to Long.MAX_VALUE: signed subtraction overflows,
        // but tokens must still be capped at burstCapacity.
        val extremeClock = FakeClock(nowNanos = Long.MIN_VALUE)
        val relay = TokenBucketRateLimiter.forRelay(extremeClock)
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())

        extremeClock.nowNanos = Long.MAX_VALUE
        repeat(32) { assertTrue(relay.tryAcquire()) }
        assertFalse(relay.tryAcquire())
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentAdmissionsNeverExceedAvailableCapacity() {
        repeat(20) {
            val relayClock = FakeClock()
            val relay = TokenBucketRateLimiter.forRelay(relayClock)
            val relayAdmitted = AtomicInt(0)

            runConcurrently(workerCount = 64) {
                if (relay.tryAcquire()) {
                    assertTrue(relayAdmitted.fetchAndAdd(1) < 32)
                }
            }
            assertEquals(32, relayAdmitted.load())
            assertFalse(relay.tryAcquire())

            // Advance by 500 ms (8 relay frames) and contend again.
            relayClock.advanceNanos(500_000_000L)
            val refillAdmitted = AtomicInt(0)
            runConcurrently(workerCount = 32) {
                if (relay.tryAcquire()) {
                    assertTrue(refillAdmitted.fetchAndAdd(1) < 8)
                }
            }
            assertEquals(8, refillAdmitted.load())
            assertFalse(relay.tryAcquire())

            val ping = TokenBucketRateLimiter.forPing(FakeClock())
            val pingAdmitted = AtomicInt(0)
            runConcurrently(workerCount = 32) {
                if (ping.tryAcquire()) {
                    assertTrue(pingAdmitted.fetchAndAdd(1) < 8)
                }
            }
            assertEquals(8, pingAdmitted.load())
            assertFalse(ping.tryAcquire())
        }
    }

    @Test
    fun highRefillRateDoesNotOverflowRefillCalculation() {
        val clock = FakeClock()
        val limiter = TokenBucketRateLimiter(
            refillRatePerSecond = Long.MAX_VALUE,
            burstCapacity = 4,
            clock = clock,
        )
        repeat(4) { assertTrue(limiter.tryAcquire()) }
        assertFalse(limiter.tryAcquire())

        clock.advanceNanos(1L)
        repeat(4) { assertTrue(limiter.tryAcquire()) }
        assertFalse(limiter.tryAcquire())

        clock.advanceNanos(Long.MAX_VALUE / 2L)
        repeat(4) { assertTrue(limiter.tryAcquire()) }
        assertFalse(limiter.tryAcquire())
    }

    private companion object {
        const val ONE_SECOND_NANOS: Long = 1_000_000_000L
    }
}
