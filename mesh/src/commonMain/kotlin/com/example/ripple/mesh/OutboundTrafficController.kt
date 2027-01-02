package com.example.ripple.mesh

/**
 * Caller-supplied F14 admission classification for outbound traffic.
 *
 * Keeps F14 independent of F6 wire-protocol frame kinds while distinguishing
 * local sends, relayed data, PING probes, and other control/ACK frames.
 */
enum class OutboundTrafficKind(val trafficClass: OutboundTrafficClass) {
    /** Locally originated data send; deferred when capacity is unavailable. */
    LOCAL_DATA(OutboundTrafficClass.DATA),

    /** Relayed data frame; rate-limited per neighbour (16/s, burst 32) and dropped on congestion. */
    RELAY_DATA(OutboundTrafficClass.DATA),

    /** Control or ACK frame other than PING; uses reserved capacity and is not PING-limited. */
    CONTROL_OR_ACK(OutboundTrafficClass.CONTROL_OR_ACK),

    /** PING probe; uses reserved capacity and is rate-limited separately (8/s, burst 8). */
    PING(OutboundTrafficClass.CONTROL_OR_ACK),
}

/** Reason an outbound submission was deferred for later retry. */
enum class DeferReason {
    LINK_FULL,
    NODE_BUDGET_FULL,
}

/** Reason an outbound submission was dropped immediately. */
enum class DropReason {
    LINK_FULL,
    NODE_BUDGET_FULL,
    RATE_LIMITED,
}

/** Result of submitting a frame through [OutboundTrafficController]. */
sealed interface AdmissionResult {
    data object Admitted : AdmissionResult
    data class Deferred(val reason: DeferReason) : AdmissionResult
    data class Dropped(val reason: DropReason) : AdmissionResult
}

/**
 * Integrates F14 capacity tracking, per-neighbour relay and separate PING rate limiting,
 * fair outbound scheduling, and aggregate diagnostics at the link admission boundary.
 *
 * Admission order:
 * 1. Validate `byteSize > 0`.
 * 2. Reserve per-link frame slot and shared node byte budget (rolling back the slot on failure).
 * 3. Resolve the relevant rate limiter outside the scheduler lock, then invoke
 *    `tryAcquire()` inside [OutboundLinkScheduler.enqueuePreReserved] only after queue lookup,
 *    allocation, and map/ring insertion succeed. On rate rejection or throw, queue/ring state
 *    and both reservations are rolled back cleanly so capacity/insertion failures never consume tokens.
 * 4. Update [diagnostics] peaks/drops.
 *
 * Note: Call [removeNeighbourLimiter] when a neighbour departs (e.g. from F12 lifecycle wiring)
 * to avoid retaining per-neighbour limiters indefinitely. Transport I/O and F6/F7/F10 event
 * producers remain outside this class.
 */
class OutboundTrafficController<S : Any, T>(
    private val linkCapacity: LinkFrameCapacity = LinkFrameCapacity.withDefaultLimits(),
    private val nodeBudget: NodeByteBudget = NodeByteBudget.withDefaultLimits(),
    private val scheduler: OutboundLinkScheduler<S, T> = OutboundLinkScheduler(linkCapacity, nodeBudget),
    private val diagnostics: MeshDiagnostics = MeshDiagnostics(),
    private val pingLimiter: TokenBucketRateLimiter = TokenBucketRateLimiter.forPing(),
    private val relayLimiterFactory: () -> TokenBucketRateLimiter = { TokenBucketRateLimiter.forRelay() },
) {
    private val relayLimiterLock = MonitorLock()
    private val relayLimiters = HashMap<S, TokenBucketRateLimiter>()

    /**
     * Attempts to admit a classified frame onto this link.
     *
     * @param source traffic source key used for round-robin rotation in [scheduler].
     * @param neighbour sending neighbour whose relay token bucket is charged for [OutboundTrafficKind.RELAY_DATA].
     * @throws IllegalArgumentException if [byteSize] is zero or negative.
     */
    fun submit(
        source: S,
        payload: T,
        byteSize: Long,
        kind: OutboundTrafficKind,
        neighbour: S = source,
    ): AdmissionResult {
        require(byteSize > 0L) {
            "byteSize must be positive, got $byteSize"
        }

        val trafficClass = kind.trafficClass

        val slotReservation = linkCapacity.tryAcquire(trafficClass)
            ?: return handleCapacityFailure(kind, isLinkFull = true)

        val byteReservation = try {
            nodeBudget.tryReserve(byteSize, trafficClass)
        } catch (t: Throwable) {
            releaseSafely(t) { slotReservation.release() }
            throw t
        } ?: run {
            val _ = slotReservation.release()
            return handleCapacityFailure(kind, isLinkFull = false)
        }

        // Resolve any per-neighbour limiter outside the scheduler lock so admission stays lock-free.
        val rateLimiter = try {
            when (kind) {
                OutboundTrafficKind.RELAY_DATA -> relayLimiterFor(neighbour)
                OutboundTrafficKind.PING -> pingLimiter
                OutboundTrafficKind.LOCAL_DATA,
                OutboundTrafficKind.CONTROL_OR_ACK,
                -> null
            }
        } catch (t: Throwable) {
            releaseSafely(t) { byteReservation.release() }
            releaseSafely(t) { slotReservation.release() }
            throw t
        }

        val admitted = scheduler.enqueuePreReserved(
            source = source,
            payload = payload,
            byteSize = byteSize,
            trafficClass = trafficClass,
            slotReservation = slotReservation,
            byteReservation = byteReservation,
            admit = { rateLimiter?.tryAcquire() ?: true },
        )

        if (!admitted) {
            if (kind == OutboundTrafficKind.RELAY_DATA) {
                diagnostics.recordRelayDrop()
            }
            return AdmissionResult.Dropped(DropReason.RATE_LIMITED)
        }

        diagnostics.recordQueuedFrames(scheduler.queuedCount())
        diagnostics.recordLinkCapacity(linkCapacity.snapshot())
        diagnostics.recordNodeBudget(nodeBudget.snapshot())

        return AdmissionResult.Admitted
    }

    /** Dequeues the next scheduled frame for the link's single writer. */
    fun pollNext(): ScheduledFrame<S, T>? = scheduler.pollNext()

    /** Clears all queued frames and releases their reservations without touching in-flight frames. */
    fun clear(): Int = scheduler.clear()

    /** Returns the number of frames currently waiting in the scheduler queues. */
    fun queuedCount(): Int = scheduler.queuedCount()

    /**
     * Removes any cached relay rate limiter for [neighbour] so departing peers do not leak state.
     *
     * Thread-safe with concurrent [submit] calls. If [neighbour] later sends another
     * [OutboundTrafficKind.RELAY_DATA] frame, a fresh limiter is created via [relayLimiterFactory].
     *
     * @return `true` if a limiter was cached and removed; `false` if [neighbour] had none.
     */
    fun removeNeighbourLimiter(neighbour: S): Boolean = relayLimiterLock.withLock {
        relayLimiters.remove(neighbour) != null
    }

    private fun handleCapacityFailure(
        kind: OutboundTrafficKind,
        isLinkFull: Boolean,
    ): AdmissionResult = when (kind) {
        OutboundTrafficKind.LOCAL_DATA,
        OutboundTrafficKind.CONTROL_OR_ACK,
        -> AdmissionResult.Deferred(
            if (isLinkFull) DeferReason.LINK_FULL else DeferReason.NODE_BUDGET_FULL,
        )

        OutboundTrafficKind.RELAY_DATA -> {
            diagnostics.recordRelayDrop()
            AdmissionResult.Dropped(
                if (isLinkFull) DropReason.LINK_FULL else DropReason.NODE_BUDGET_FULL,
            )
        }

        OutboundTrafficKind.PING -> AdmissionResult.Dropped(
            if (isLinkFull) DropReason.LINK_FULL else DropReason.NODE_BUDGET_FULL,
        )
    }

    private fun relayLimiterFor(neighbour: S): TokenBucketRateLimiter = relayLimiterLock.withLock {
        relayLimiters.getOrPut(neighbour) { relayLimiterFactory() }
    }

    private inline fun releaseSafely(primary: Throwable, releaseAction: () -> Boolean) {
        try {
            val _ = releaseAction()
        } catch (cleanupError: Throwable) {
            primary.addSuppressed(cleanupError)
        }
    }
}
