package com.example.ripple.mesh

/**
 * Action emitted by [IdleProbeTracker.evaluate] for a single active link session.
 */
sealed interface IdleProbeAction {
    /** No probe is due and the session remains open. */
    data object None : IdleProbeAction

    /** Send a probe carrying the 4-byte [probeId] (matches F6 `PING`/`PONG`). */
    data class SendProbe(val probeId: Int) : IdleProbeAction

    /** Silent link exceeded its missed-reply threshold and must be closed immediately. */
    data class CloseLink(val missedReplies: Int) : IdleProbeAction
}

/**
 * Deterministic per-session idle-probe state machine for F12.
 *
 * Defaults follow the Ripple mesh specification: probe silent links every 20 seconds
 * and close after 3 missed replies.
 *
 * Not thread-safe on its own; callers should drive it from a single link/session owner.
 */
class IdleProbeTracker(
    initialActivityMillis: Long,
    val probeIntervalMillis: Long = DEFAULT_PROBE_INTERVAL_MILLIS,
    val maxMissedProbes: Int = DEFAULT_MAX_MISSED_PROBES,
    initialProbeId: Int = 1,
) {
    init {
        require(probeIntervalMillis > 0L) {
            "probeIntervalMillis must be positive, got $probeIntervalMillis"
        }
        require(maxMissedProbes > 0) {
            "maxMissedProbes must be positive, got $maxMissedProbes"
        }
    }

    private var lastActivityMillis: Long = initialActivityMillis
    private var lastProbeMillis: Long? = null
    private var nextProbeId: Int = initialProbeId

    var inFlightProbeId: Int? = null
        private set

    var missedReplies: Int = 0
        private set

    var isClosed: Boolean = false
        private set

    /**
     * Resets idle timing and missed-reply state on any verified inbound activity.
     *
     * Backwards timestamps never rewind the idle high-water mark.
     */
    fun onInboundActivity(nowMillis: Long) {
        if (isClosed) {
            return
        }
        if (nowMillis > lastActivityMillis) {
            lastActivityMillis = nowMillis
        }
        lastProbeMillis = null
        inFlightProbeId = null
        missedReplies = 0
    }

    /**
     * Handles an inbound probe reply.
     *
     * @return `true` if [probeId] matched the current in-flight probe and reset idle state;
     *   `false` if the tracker is closed or the reply is stale/unmatched.
     */
    fun onProbeReply(probeId: Int, nowMillis: Long): Boolean {
        if (isClosed || inFlightProbeId != probeId) {
            return false
        }
        onInboundActivity(nowMillis)
        return true
    }

    /**
     * Evaluates whether a probe should be sent or the silent link should be closed.
     *
     * Advances at most one probe interval per call so a long process pause does not
     * immediately close a link without first sending a probe and waiting for its reply.
     */
    fun evaluate(nowMillis: Long): IdleProbeAction {
        if (isClosed) {
            return IdleProbeAction.None
        }

        val referenceMillis = lastProbeMillis ?: lastActivityMillis
        if (nowMillis <= referenceMillis) {
            return IdleProbeAction.None
        }
        val elapsedMillis = nowMillis - referenceMillis
        if (elapsedMillis < 0L || elapsedMillis < probeIntervalMillis) {
            return IdleProbeAction.None
        }

        if (inFlightProbeId != null) {
            missedReplies++
            if (missedReplies >= maxMissedProbes) {
                inFlightProbeId = null
                lastProbeMillis = null
                isClosed = true
                return IdleProbeAction.CloseLink(missedReplies)
            }
        }

        val probeId = nextProbeId++
        inFlightProbeId = probeId
        lastProbeMillis = nowMillis
        return IdleProbeAction.SendProbe(probeId)
    }

    /** Marks this tracker closed so subsequent callbacks and evaluations are ignored. */
    fun close() {
        isClosed = true
        inFlightProbeId = null
        lastProbeMillis = null
    }

    companion object {
        /** F12 idle probe interval: 20 seconds. */
        const val DEFAULT_PROBE_INTERVAL_MILLIS: Long = 20_000L

        /** F12 missed probe threshold before closing a silent link. */
        const val DEFAULT_MAX_MISSED_PROBES: Int = 3
    }
}
