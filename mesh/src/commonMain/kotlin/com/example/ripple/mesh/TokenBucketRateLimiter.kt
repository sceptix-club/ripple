package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.time.TimeSource

/**
 * Injectable monotonic clock returning nanoseconds from an arbitrary origin.
 */
fun interface MonotonicClock {
    fun nowNanos(): Long
}

/**
 * Thread-safe token-bucket rate limiter using exact integer nanosecond accounting.
 *
 * Each admitted call consumes one token. Callers are responsible for validating and
 * classifying frames (for example, distinguishing relay frames from PINGs).
 */
@OptIn(ExperimentalAtomicApi::class)
class TokenBucketRateLimiter(
    val refillRatePerSecond: Long,
    val burstCapacity: Int,
    private val clock: MonotonicClock = defaultMonotonicClock,
) {
    init {
        require(refillRatePerSecond > 0L) {
            "refillRatePerSecond must be positive, got $refillRatePerSecond"
        }
        require(burstCapacity > 0) {
            "burstCapacity must be positive, got $burstCapacity"
        }
    }

    private val maxTokensNanos: Long = burstCapacity.toLong() * NANOS_PER_SECOND
    private val state = AtomicReference(
        BucketState(
            tokensNanos = maxTokensNanos,
            lastRefillNanos = clock.nowNanos(),
        ),
    )

    /**
     * Attempts to admit a single unit (such as a relay frame or PING).
     *
     * @return `true` if a token was available and consumed; `false` otherwise.
     */
    fun tryAcquire(): Boolean {
        val nowNanos = clock.nowNanos()
        while (true) {
            val current = state.load()
            val refilledTokens: Long
            val updatedTimestamp: Long

            if (nowNanos <= current.lastRefillNanos) {
                refilledTokens = current.tokensNanos
                updatedTimestamp = current.lastRefillNanos
            } else {
                val elapsedNanos = nowNanos - current.lastRefillNanos
                refilledTokens = if (elapsedNanos < 0L) {
                    // Signed subtraction overflowed: elapsed time exceeds Long.MAX_VALUE ns.
                    maxTokensNanos
                } else {
                    addTokens(current.tokensNanos, elapsedNanos)
                }
                updatedTimestamp = nowNanos
            }

            if (refilledTokens < NANOS_PER_SECOND) {
                val updated = BucketState(refilledTokens, updatedTimestamp)
                if (updated == current || state.compareAndSet(current, updated)) {
                    return false
                }
                continue
            }

            val updated = BucketState(refilledTokens - NANOS_PER_SECOND, updatedTimestamp)
            if (state.compareAndSet(current, updated)) {
                return true
            }
        }
    }

    private fun addTokens(currentTokensNanos: Long, elapsedNanos: Long): Long {
        val deficit = maxTokensNanos - currentTokensNanos
        if (deficit <= 0L) {
            return maxTokensNanos
        }
        if (elapsedNanos > Long.MAX_VALUE / refillRatePerSecond) {
            return maxTokensNanos
        }
        val added = elapsedNanos * refillRatePerSecond
        return if (added >= deficit) maxTokensNanos else currentTokensNanos + added
    }

    private data class BucketState(
        val tokensNanos: Long,
        val lastRefillNanos: Long,
    )

    companion object {
        private const val NANOS_PER_SECOND: Long = 1_000_000_000L

        /** F14 relay admission limit: 16 frames per second per neighbour. */
        const val RELAY_REFILL_RATE_PER_SECOND: Long = 16L

        /** F14 relay burst capacity: 32 frames per neighbour. */
        const val RELAY_BURST_CAPACITY: Int = 32

        /** F14 PING admission limit: 8 PINGs per second. */
        const val PING_REFILL_RATE_PER_SECOND: Long = 8L

        /** F14 PING burst capacity: 8 PINGs. */
        const val PING_BURST_CAPACITY: Int = 8

        private val defaultClockOrigin = TimeSource.Monotonic.markNow()

        private val defaultMonotonicClock: MonotonicClock = MonotonicClock {
            defaultClockOrigin.elapsedNow().inWholeNanoseconds
        }

        /** Creates a limiter configured for F14 relay frame admissions (16/s, burst 32). */
        fun forRelay(clock: MonotonicClock = defaultMonotonicClock): TokenBucketRateLimiter =
            TokenBucketRateLimiter(
                refillRatePerSecond = RELAY_REFILL_RATE_PER_SECOND,
                burstCapacity = RELAY_BURST_CAPACITY,
                clock = clock,
            )

        /** Creates a limiter configured for F14 PING admissions (8/s, burst 8). */
        fun forPing(clock: MonotonicClock = defaultMonotonicClock): TokenBucketRateLimiter =
            TokenBucketRateLimiter(
                refillRatePerSecond = PING_REFILL_RATE_PER_SECOND,
                burstCapacity = PING_BURST_CAPACITY,
                clock = clock,
            )
    }
}
