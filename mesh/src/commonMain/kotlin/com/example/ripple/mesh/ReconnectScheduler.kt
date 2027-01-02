package com.example.ripple.mesh

import kotlin.random.Random

/**
 * Terminal reason that halts automatic reconnect attempts until an explicit user reset.
 */
enum class ReconnectStopReason {
    USER_DISCONNECT,
    PERMISSION_DENIED,
    VERIFICATION_FAILED,
}

/**
 * Deterministic exponential-backoff reconnect scheduler with bounded jitter for F12.
 *
 * Base delays double from [initialDelayMillis] (default 1 s) up to [maxDelayMillis] (default 30 s).
 * Equal jitter scales each attempt's delay uniformly into `[base / 2, base]` using [jitterProvider],
 * avoiding both zero-delay tight loops and exceeding the 30-second cap.
 */
class ReconnectScheduler(
    val initialDelayMillis: Long = DEFAULT_INITIAL_DELAY_MILLIS,
    val maxDelayMillis: Long = DEFAULT_MAX_DELAY_MILLIS,
    private val jitterProvider: () -> Double = { Random.nextDouble() },
) {
    init {
        require(initialDelayMillis > 0L) {
            "initialDelayMillis must be positive, got $initialDelayMillis"
        }
        require(maxDelayMillis >= initialDelayMillis) {
            "maxDelayMillis ($maxDelayMillis) must be >= initialDelayMillis ($initialDelayMillis)"
        }
    }

    var attemptCount: Int = 0
        private set

    var nextRetryAtMillis: Long? = null
        private set

    var stopReason: ReconnectStopReason? = null
        private set

    val isStopped: Boolean
        get() = stopReason != null

    /**
     * Schedules the next reconnect attempt after a retryable disconnect.
     *
     * @return the monotonic timestamp (`nowMillis + jitteredDelay`) when the next attempt is due,
     *   or `null` if automatic reconnect has been stopped.
     */
    fun scheduleNext(nowMillis: Long): Long? {
        if (isStopped) {
            return null
        }
        val baseDelay = baseDelayMillisForAttempt(attemptCount)
        attemptCount++
        val delayMillis = applyJitter(baseDelay)
        val retryAt = if (delayMillis > Long.MAX_VALUE - nowMillis) {
            Long.MAX_VALUE
        } else {
            nowMillis + delayMillis
        }
        nextRetryAtMillis = retryAt
        return retryAt
    }

    /** Returns `true` when reconnect is active, scheduled, and due at [nowMillis]. */
    fun isDue(nowMillis: Long): Boolean {
        val retryAt = nextRetryAtMillis ?: return false
        return !isStopped && nowMillis >= retryAt
    }

    /**
     * Clears any pending retry timestamp while an attempt is currently in flight,
     * preserving [attemptCount] so consecutive failures continue backing off.
     */
    fun markAttemptStarted() {
        nextRetryAtMillis = null
    }

    /**
     * Resets backoff state after a link completes verification.
     *
     * Does not clear a prior [stopReason].
     */
    fun markConnected() {
        attemptCount = 0
        nextRetryAtMillis = null
    }

    /**
     * Stops further automatic reconnect attempts until [reset] is explicitly called.
     */
    fun stop(reason: ReconnectStopReason) {
        stopReason = reason
        nextRetryAtMillis = null
    }

    /**
     * Clears any stop reason, backoff counter, and pending retry (for an explicit user reconnect).
     */
    fun reset() {
        stopReason = null
        attemptCount = 0
        nextRetryAtMillis = null
    }

    private fun baseDelayMillisForAttempt(zeroBasedAttempt: Int): Long {
        var delay = initialDelayMillis
        repeat(zeroBasedAttempt) {
            if (delay >= maxDelayMillis) {
                return maxDelayMillis
            }
            delay = if (delay > maxDelayMillis / 2L) maxDelayMillis else delay * 2L
        }
        return delay
    }

    private fun applyJitter(baseDelayMillis: Long): Long {
        val raw = jitterProvider()
        val factor = if (raw.isNaN()) 0.5 else raw.coerceIn(0.0, 1.0)
        val minDelay = baseDelayMillis / 2L
        val spread = baseDelayMillis - minDelay
        val jittered = minDelay + (spread.toDouble() * factor).toLong()
        return jittered.coerceIn(1L, maxDelayMillis)
    }

    companion object {
        /** F12 initial reconnect delay: 1 second. */
        const val DEFAULT_INITIAL_DELAY_MILLIS: Long = 1_000L

        /** F12 maximum reconnect delay cap: 30 seconds. */
        const val DEFAULT_MAX_DELAY_MILLIS: Long = 30_000L
    }
}
