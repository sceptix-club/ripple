package com.example.ripple.mesh

import kotlin.random.Random
import kotlin.time.TimeSource

/**
 * Immutable token uniquely identifying one link session generation.
 *
 * Callbacks carrying an outdated [sessionId] or closed handle are ignored by
 * [PeerConnectionManager].
 */
data class LinkSessionHandle(
    val linkKey: String,
    val peerId: String,
    val sessionId: Long,
)

/**
 * Reason a link session ended.
 */
enum class DisconnectReason {
    NORMAL_EXIT,
    USER_DISCONNECT,
    NEARBY_DISCONNECTED,
    SERVICE_LOST,
    SOCKET_CLOSED,
    GATT_DISCONNECTED,
    RADIO_LOST,
    IDLE_TIMEOUT,
    PERMISSION_DENIED,
    VERIFICATION_FAILED,
}

/**
 * Result of handling a disconnect callback for a [LinkSessionHandle].
 */
sealed interface DisconnectOutcome {
    /** The callback belonged to a previous or already-closed session and was ignored. */
    data object IgnoredStaleSession : DisconnectOutcome

    /** The active session was closed and cleaned up. */
    data class Closed(
        val peerRemoved: Boolean,
        val reconnectAtMillis: Long?,
        val reconnectStopReason: ReconnectStopReason?,
    ) : DisconnectOutcome
}

/**
 * Snapshot of a scheduled reconnect attempt that is ready to run.
 */
data class PendingReconnect(
    val linkKey: String,
    val peerId: String,
    val retryAtMillis: Long,
    val attemptCount: Int,
)

/**
 * Callbacks invoked by [PeerConnectionManager] at lifecycle boundaries.
 *
 * Keeps F12 independent of Google Nearby Connections, optional BLE fallback transports,
 * F6 packet codecs, F7 routing, and F9/F10/F11 queues.
 */
interface PeerRecoveryCallbacks {
    /** Sends a best-effort LEAVE frame during normal exit or user disconnect. */
    fun sendLeave(handle: LinkSessionHandle): Boolean = true

    /** Sends a probe frame carrying the 4-byte [probeId] over a silent link. */
    fun sendProbe(handle: LinkSessionHandle, probeId: Int): Boolean = true

    /**
     * Invoked only after a peer's last verified direct link closes.
     *
     * Use this to invalidate direct-link state and route hints — do **not** clear
     * end-to-end encryption sessions here, since multi-hop paths may still exist.
     */
    fun onPeerRemoved(peerId: String) {}

    /** Invoked after a link completes verification so callers can re-evaluate pending routes and queues. */
    fun onReevaluateRoutesAndQueues(peerId: String, handle: LinkSessionHandle) {}

    /** Invoked when automatic reconnect is scheduled for [linkKey]. */
    fun onReconnectScheduled(linkKey: String, peerId: String, retryAtMillis: Long) {}

    /** Invoked when automatic reconnect is halted for [linkKey]. */
    fun onReconnectStopped(linkKey: String, peerId: String, reason: ReconnectStopReason) {}

    /** Invoked whenever an active session is closed. */
    fun onSessionClosed(handle: LinkSessionHandle, reason: DisconnectReason) {}
}

/**
 * Coordinates F12 peer departure and recovery across one or more links per peer:
 * - Best-effort LEAVE on normal exit / user disconnect.
 * - Immediate cleanup on Nearby disconnect, service loss, radio loss, or fallback transport loss.
 * - Session-generation filtering so late callbacks from old sessions are ignored.
 * - Idle probing (20 s interval, close after 3 missed replies).
 * - Multi-link verified peer registry (removes direct peer only after last verified link closes).
 * - Exponential-backoff jittered reconnect (1 s to 30 s) stopped on user disconnect,
 *   denied permission, or failed verification.
 * - Reverification requirement and route/queue re-evaluation hook on restored links.
 *
 * Designed for single-dispatcher/actor ownership (matching Ripple's coroutine mesh architecture).
 */
class PeerConnectionManager(
    private val callbacks: PeerRecoveryCallbacks = object : PeerRecoveryCallbacks {},
    private val clock: () -> Long = defaultMonotonicMillis(),
    private val jitterProvider: () -> Double = { Random.nextDouble() },
    private val probeIntervalMillis: Long = IdleProbeTracker.DEFAULT_PROBE_INTERVAL_MILLIS,
    private val maxMissedProbes: Int = IdleProbeTracker.DEFAULT_MAX_MISSED_PROBES,
    private val initialReconnectDelayMillis: Long = ReconnectScheduler.DEFAULT_INITIAL_DELAY_MILLIS,
    private val maxReconnectDelayMillis: Long = ReconnectScheduler.DEFAULT_MAX_DELAY_MILLIS,
) {
    private var nextSessionId: Long = 1L
    private val activeSessions = HashMap<String, ActiveSession>()
    private val verifiedLinksByPeer = HashMap<String, MutableSet<LinkSessionHandle>>()
    private val reconnectStates = HashMap<String, ReconnectEntry>()

    /**
     * Opens a new unverified session for [linkKey] targeting [peerId].
     *
     * Any previous active session for [linkKey] is superseded immediately (its future
     * callbacks become stale and are ignored). Reconnecting links must call [onLinkVerified]
     * before [peerId] counts as a direct peer again.
     *
     * @param userInitiated when `true`, clears any prior reconnect stop reason on [linkKey].
     */
    fun openSession(
        linkKey: String,
        peerId: String,
        userInitiated: Boolean = false,
    ): LinkSessionHandle {
        val now = clock()
        activeSessions.remove(linkKey)?.let { previous ->
            previous.probeTracker.close()
            val peerRemoved = removeVerifiedLink(previous.handle)
            callbacks.onSessionClosed(previous.handle, DisconnectReason.SOCKET_CLOSED)
            if (peerRemoved) {
                callbacks.onPeerRemoved(previous.handle.peerId)
            }
        }

        val reconnect = getOrCreateReconnect(linkKey, peerId)
        if (userInitiated) {
            reconnect.scheduler.reset()
        } else {
            reconnect.scheduler.markAttemptStarted()
        }

        val handle = LinkSessionHandle(
            linkKey = linkKey,
            peerId = peerId,
            sessionId = nextSessionId++,
        )
        activeSessions[linkKey] = ActiveSession(
            handle = handle,
            probeTracker = IdleProbeTracker(
                initialActivityMillis = now,
                probeIntervalMillis = probeIntervalMillis,
                maxMissedProbes = maxMissedProbes,
            ),
        )
        return handle
    }

    /**
     * Marks an active session as verified after offline identity verification succeeds.
     *
     * Resets reconnect backoff, registers the peer as direct, and notifies the caller to
     * re-evaluate pending routes and queues.
     *
     * @return `false` if [handle] is stale or closed.
     */
    fun onLinkVerified(handle: LinkSessionHandle): Boolean {
        val session = activeSessionOrNull(handle) ?: return false
        val now = clock()
        session.probeTracker.onInboundActivity(now)
        session.verified = true
        verifiedLinksByPeer.getOrPut(handle.peerId) { LinkedHashSet() }.add(handle)
        getOrCreateReconnect(handle.linkKey, handle.peerId).scheduler.markConnected()
        callbacks.onReevaluateRoutesAndQueues(handle.peerId, handle)
        return true
    }

    /**
     * Records verified inbound activity for [handle], resetting its idle timer and missed replies.
     *
     * @return `false` if [handle] is stale or closed.
     */
    fun onInboundActivity(handle: LinkSessionHandle): Boolean {
        val session = activeSessionOrNull(handle) ?: return false
        session.probeTracker.onInboundActivity(clock())
        return true
    }

    /**
     * Handles an inbound probe reply carrying [probeId] for [handle].
     *
     * @return `true` if [handle] is active and [probeId] matched the current in-flight probe;
     *   `false` if stale, closed, or unmatched.
     */
    fun onProbeReply(handle: LinkSessionHandle, probeId: Int): Boolean {
        val session = activeSessionOrNull(handle) ?: return false
        return session.probeTracker.onProbeReply(probeId, clock())
    }

    /**
     * Handles an immediate disconnect (Nearby disconnect, service loss, radio loss, fallback
     * socket/GATT loss, idle timeout, user disconnect, permission denial, or failed verification).
     */
    fun onLinkDisconnected(
        handle: LinkSessionHandle,
        reason: DisconnectReason,
    ): DisconnectOutcome {
        val session = activeSessionOrNull(handle) ?: return DisconnectOutcome.IgnoredStaleSession
        return closeActiveSession(session, reason, sendBestEffortLeave = false)
    }

    /**
     * Performs a normal/user-initiated disconnect on [linkKey], sending a best-effort LEAVE,
     * removing the link immediately, and stopping automatic reconnect.
     */
    fun disconnectByUser(linkKey: String): DisconnectOutcome {
        val session = activeSessions[linkKey] ?: run {
            reconnectStates[linkKey]?.let { entry ->
                if (!entry.scheduler.isStopped) {
                    entry.scheduler.stop(ReconnectStopReason.USER_DISCONNECT)
                    callbacks.onReconnectStopped(linkKey, entry.peerId, ReconnectStopReason.USER_DISCONNECT)
                }
            }
            return DisconnectOutcome.IgnoredStaleSession
        }
        return closeActiveSession(session, DisconnectReason.USER_DISCONNECT, sendBestEffortLeave = true)
    }

    /**
     * Gracefully shuts down all active links, sending a best-effort LEAVE on each and stopping reconnects.
     */
    fun shutdown() {
        val sessions = activeSessions.values.toList()
        for (session in sessions) {
            if (activeSessionOrNull(session.handle) != null) {
                closeActiveSession(session, DisconnectReason.NORMAL_EXIT, sendBestEffortLeave = true)
            }
        }
        for ((linkKey, entry) in reconnectStates) {
            if (!entry.scheduler.isStopped) {
                entry.scheduler.stop(ReconnectStopReason.USER_DISCONNECT)
                callbacks.onReconnectStopped(linkKey, entry.peerId, ReconnectStopReason.USER_DISCONNECT)
            }
        }
    }

    /**
     * Evaluates idle probes for all active verified sessions at [nowMillis].
     *
     * Sends probes when due and closes links after three missed replies, scheduling reconnect.
     */
    fun evaluateIdleProbes(nowMillis: Long = clock()) {
        val sessions = activeSessions.values.toList()
        for (session in sessions) {
            if (activeSessionOrNull(session.handle) == null || !session.verified) {
                continue
            }
            when (val action = session.probeTracker.evaluate(nowMillis)) {
                IdleProbeAction.None -> Unit
                is IdleProbeAction.SendProbe -> {
                    try {
                        val _ = callbacks.sendProbe(session.handle, action.probeId)
                    } catch (_: Throwable) {
                        // Treat failed probe dispatch as an unanswered probe on the next interval.
                    }
                }

                is IdleProbeAction.CloseLink -> {
                    closeActiveSession(session, DisconnectReason.IDLE_TIMEOUT, sendBestEffortLeave = false)
                }
            }
        }
    }

    /** Returns all links whose reconnect backoff has expired at [nowMillis]. */
    fun dueReconnects(nowMillis: Long = clock()): List<PendingReconnect> {
        val due = mutableListOf<PendingReconnect>()
        for ((linkKey, entry) in reconnectStates) {
            if (linkKey in activeSessions) {
                continue
            }
            val retryAt = entry.scheduler.nextRetryAtMillis ?: continue
            if (entry.scheduler.isDue(nowMillis)) {
                due.add(
                    PendingReconnect(
                        linkKey = linkKey,
                        peerId = entry.peerId,
                        retryAtMillis = retryAt,
                        attemptCount = entry.scheduler.attemptCount,
                    ),
                )
            }
        }
        return due
    }

    /** Returns the currently active session handle for [linkKey], or `null`. */
    fun activeSession(linkKey: String): LinkSessionHandle? = activeSessions[linkKey]?.handle

    /** Returns `true` if [peerId] currently has at least one verified active link. */
    fun isDirectPeer(peerId: String): Boolean = !verifiedLinksByPeer[peerId].isNullOrEmpty()

    /** Returns a snapshot of all currently connected direct peer IDs. */
    fun directPeers(): Set<String> = verifiedLinksByPeer.keys.toSet()

    /** Returns the stop reason for [linkKey], or `null` if reconnect is allowed. */
    fun reconnectStopReason(linkKey: String): ReconnectStopReason? = reconnectStates[linkKey]?.scheduler?.stopReason

    private fun closeActiveSession(
        session: ActiveSession,
        reason: DisconnectReason,
        sendBestEffortLeave: Boolean,
    ): DisconnectOutcome.Closed {
        val handle = session.handle
        // Remove before invoking external callbacks so re-entrant calls see closed state.
        activeSessions.remove(handle.linkKey)
        session.probeTracker.close()

        if (sendBestEffortLeave) {
            try {
                val _ = callbacks.sendLeave(handle)
            } catch (_: Throwable) {
                // LEAVE is strictly best-effort on normal exit / user disconnect.
            }
        }

        val peerRemoved = removeVerifiedLink(handle)
        callbacks.onSessionClosed(handle, reason)
        if (peerRemoved) {
            callbacks.onPeerRemoved(handle.peerId)
        }

        val stopReason = stopReasonFor(reason)
        val entry = getOrCreateReconnect(handle.linkKey, handle.peerId)
        val retryAt: Long?
        if (stopReason != null) {
            entry.scheduler.stop(stopReason)
            callbacks.onReconnectStopped(handle.linkKey, handle.peerId, stopReason)
            retryAt = null
        } else {
            retryAt = entry.scheduler.scheduleNext(clock())
            if (retryAt != null) {
                callbacks.onReconnectScheduled(handle.linkKey, handle.peerId, retryAt)
            }
        }

        return DisconnectOutcome.Closed(
            peerRemoved = peerRemoved,
            reconnectAtMillis = retryAt,
            reconnectStopReason = entry.scheduler.stopReason,
        )
    }

    private fun removeVerifiedLink(handle: LinkSessionHandle): Boolean {
        val links = verifiedLinksByPeer[handle.peerId] ?: return false
        val removed = links.remove(handle)
        if (removed && links.isEmpty()) {
            verifiedLinksByPeer.remove(handle.peerId)
            return true
        }
        return false
    }

    private fun activeSessionOrNull(handle: LinkSessionHandle): ActiveSession? {
        val current = activeSessions[handle.linkKey] ?: return null
        return if (current.handle == handle) current else null
    }

    private fun getOrCreateReconnect(linkKey: String, peerId: String): ReconnectEntry {
        val existing = reconnectStates[linkKey]
        if (existing != null) {
            existing.peerId = peerId
            return existing
        }
        return ReconnectEntry(
            peerId = peerId,
            scheduler = ReconnectScheduler(
                initialDelayMillis = initialReconnectDelayMillis,
                maxDelayMillis = maxReconnectDelayMillis,
                jitterProvider = jitterProvider,
            ),
        ).also { reconnectStates[linkKey] = it }
    }

    private fun stopReasonFor(reason: DisconnectReason): ReconnectStopReason? = when (reason) {
        DisconnectReason.NORMAL_EXIT,
        DisconnectReason.USER_DISCONNECT,
        -> ReconnectStopReason.USER_DISCONNECT

        DisconnectReason.PERMISSION_DENIED -> ReconnectStopReason.PERMISSION_DENIED
        DisconnectReason.VERIFICATION_FAILED -> ReconnectStopReason.VERIFICATION_FAILED

        DisconnectReason.NEARBY_DISCONNECTED,
        DisconnectReason.SERVICE_LOST,
        DisconnectReason.SOCKET_CLOSED,
        DisconnectReason.GATT_DISCONNECTED,
        DisconnectReason.RADIO_LOST,
        DisconnectReason.IDLE_TIMEOUT,
        -> null
    }

    private class ActiveSession(
        val handle: LinkSessionHandle,
        val probeTracker: IdleProbeTracker,
        var verified: Boolean = false,
    )

    private class ReconnectEntry(
        var peerId: String,
        val scheduler: ReconnectScheduler,
    )

    companion object {
        private fun defaultMonotonicMillis(): () -> Long {
            val origin = TimeSource.Monotonic.markNow()
            return { origin.elapsedNow().inWholeMilliseconds }
        }
    }
}
