package com.example.ripple.mesh.routing

/**
 * Coordinates F8 reverse-path learning, origin route hints, neighbour eligibility checks,
 * link-loss invalidation, and retry-hint bypass.
 *
 * Does not implement F5 transports, F6 binary framing, F7 flooding/deduplication, or F10
 * receipt generation/retry scheduling. Those teams plug in via the injected F8-owned
 * integration boundary contracts.
 *
 * Not thread-safe; callers serialize access on the router's single event loop / mutex.
 */
class F8ReturnPathCoordinator(
    private val localNodeId: F8NodeId,
    private val clock: F8Clock,
    private val neighbourEligibility: F8NeighbourEligibility,
    private val directPeerLookup: F8DirectPeerLookup,
    private val pendingSendMatcher: F8PendingSendMatcher,
    private val policy: F8Policy = F8Policy(),
) : F8RetryHintControl {
    private data class RetryBypassEntry(
        val bypassAllHints: Boolean,
        val bypassedNeighbours: MutableSet<F8NeighbourId>,
        val expiresAtMonotonicMillis: Long,
    )

    private val reversePathCache = F8ReversePathCache(clock, policy)
    private val routeHintCache = F8RouteHintCache(clock, policy)
    private val retryBypasses = LinkedHashMap<F8RetryKey, RetryBypassEntry>()

    /**
     * Records the first-seen incoming neighbour for an inbound DATA packet.
     * Duplicate DATA preserves the original ingress neighbour and expiry.
     */
    fun onDataReceived(observation: F8DataObservation): F8ReversePathRecordResult {
        if (observation.hopsLeft < 0 || observation.hopsLeft >= policy.maxHops) {
            return F8ReversePathRecordResult.REJECTED_INVALID_HOPS
        }
        if (neighbourEligibility.statusOf(observation.incomingNeighbour) == F8NeighbourStatus.DISCONNECTED) {
            invalidateNeighbour(observation.incomingNeighbour)
            return F8ReversePathRecordResult.REJECTED_DISCONNECTED
        }
        val key = F8ReversePathKey(
            sourceId = observation.sourceId,
            destinationId = observation.destinationId,
            messageId = observation.messageId,
        )
        return reversePathCache.recordFirstReceiptAt(
            key = key,
            incomingNeighbour = observation.incomingNeighbour,
            expiresAtEpochSeconds = observation.expiresAtEpochSeconds,
            nowMonotonicMillis = clock.monotonicMillis(),
            nowEpochMillis = clock.epochMillis(),
        )
    }

    /**
     * Evaluates an inbound ACK and learns a sender route hint only when this node is
     * the original sender, the ACK is verified, unexpired, valid-hop, matches an
     * active pending send, and did not arrive over a disconnected, stale, or ineligible neighbour.
     *
     * A `CONGESTED` neighbour still teaches the route because congestion is transient queue
     * backpressure rather than route invalidity; subsequent lookups skip it until eligible.
     */
    fun onAckReceived(observation: F8AckObservation): F8LearnResult {
        if (observation.destinationId != localNodeId) {
            return F8LearnResult.REJECTED_NOT_ORIGIN
        }
        if (!observation.isVerified) {
            return F8LearnResult.REJECTED_UNVERIFIED
        }
        if (observation.hopsLeft < 0 || observation.hopsLeft >= policy.maxHops) {
            return F8LearnResult.REJECTED_INVALID_HOPS
        }
        val remainingPacketMillis = F8TimeMath.remainingPacketLifetimeMillis(
            expiresAtEpochSeconds = observation.expiresAtEpochSeconds,
            nowEpochMillis = clock.epochMillis(),
        )
        if (remainingPacketMillis <= 0L) {
            return F8LearnResult.REJECTED_EXPIRED
        }
        if (!pendingSendMatcher.isAwaitingAck(observation.sourceId, observation.messageId)) {
            return F8LearnResult.REJECTED_NOT_MATCHING_PENDING_SEND
        }
        when (neighbourEligibility.statusOf(observation.incomingNeighbour)) {
            F8NeighbourStatus.DISCONNECTED -> {
                invalidateNeighbour(observation.incomingNeighbour)
                return F8LearnResult.REJECTED_DISCONNECTED
            }
            F8NeighbourStatus.STALE -> return F8LearnResult.REJECTED_STALE
            F8NeighbourStatus.INELIGIBLE -> return F8LearnResult.REJECTED_INELIGIBLE
            F8NeighbourStatus.ELIGIBLE,
            F8NeighbourStatus.CONGESTED,
            -> Unit
        }

        routeHintCache.record(
            destinationId = observation.sourceId,
            nextHop = observation.incomingNeighbour,
        )
        clearRetryBypass(observation.sourceId, observation.messageId)
        return F8LearnResult.LEARNED
    }

    /**
     * Looks up a reverse-path next hop for an ACK packet when no usable direct
     * verified link to the ACK destination (original DATA source) exists.
     */
    fun lookupAckHint(request: F8AckHintRequest): F8HintResult {
        if (request.remainingHops <= 0 || request.remainingHops > policy.maxHops) {
            return F8HintResult.Fallback(F8FallbackReason.HOP_BUDGET_EXHAUSTED)
        }
        if (hasUsableDirectLink(request.ackDestinationId, request.incomingNeighbour, request.excludedNeighbours)) {
            return F8HintResult.Fallback(F8FallbackReason.DIRECT_LINK_PREFERRED)
        }

        val candidate = when (
            val lookup = reversePathCache.lookupForAck(
                ackSourceId = request.ackSourceId,
                ackDestinationId = request.ackDestinationId,
                messageId = request.messageId,
            )
        ) {
            is F8CacheLookup.Hit -> lookup.value
            F8CacheLookup.Expired -> return F8HintResult.Fallback(F8FallbackReason.HINT_EXPIRED)
            F8CacheLookup.Missing -> return F8HintResult.Fallback(F8FallbackReason.NO_HINT)
        }

        if (candidate == request.incomingNeighbour || candidate in request.excludedNeighbours) {
            return F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_EXCLUDED)
        }

        return checkEligibility(candidate, F8HintSource.REVERSE_PATH)
    }

    /**
     * Looks up a learned next-hop hint for an outgoing or forwarded DATA packet.
     */
    fun lookupDataHint(request: F8DataHintRequest): F8HintResult {
        if (request.remainingHops <= 0 || request.remainingHops > policy.maxHops) {
            return F8HintResult.Fallback(F8FallbackReason.HOP_BUDGET_EXHAUSTED)
        }
        if (request.bypassRouteHint) {
            return F8HintResult.Fallback(F8FallbackReason.BYPASSED_FOR_RETRY)
        }
        if (hasUsableDirectLink(request.destinationId, incomingNeighbour = null, request.excludedNeighbours)) {
            return F8HintResult.Fallback(F8FallbackReason.DIRECT_LINK_PREFERRED)
        }

        val nowMonotonic = clock.monotonicMillis()
        purgeExpiredBypassesAt(nowMonotonic)
        val bypass = retryBypasses[F8RetryKey(request.destinationId, request.messageId)]
        if (bypass != null && bypass.bypassAllHints) {
            return F8HintResult.Fallback(F8FallbackReason.BYPASSED_FOR_RETRY)
        }

        val candidate = when (val lookup = routeHintCache.lookup(request.destinationId)) {
            is F8CacheLookup.Hit -> lookup.value
            F8CacheLookup.Expired -> return F8HintResult.Fallback(F8FallbackReason.HINT_EXPIRED)
            F8CacheLookup.Missing -> return F8HintResult.Fallback(F8FallbackReason.NO_HINT)
        }

        if (bypass != null && candidate in bypass.bypassedNeighbours) {
            return F8HintResult.Fallback(F8FallbackReason.BYPASSED_FOR_RETRY)
        }
        if (candidate in request.excludedNeighbours) {
            return F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_EXCLUDED)
        }

        return checkEligibility(candidate, F8HintSource.LEARNED_ROUTE)
    }

    /**
     * Resolves an ACK hint or delegates to the F7-supplied [fallbackRouter].
     * Never returns forwarding targets when the hop budget is exhausted.
     */
    fun resolveAckNextHops(
        request: F8AckHintRequest,
        fallbackRouter: F8FallbackRouter,
    ): F8NextHopResolution {
        val hintResult = lookupAckHint(request)
        val excluded = if (request.incomingNeighbour != null) {
            request.excludedNeighbours + request.incomingNeighbour
        } else {
            request.excludedNeighbours
        }
        return resolveWithFallback(hintResult, excluded, request.remainingHops, fallbackRouter)
    }

    /**
     * Resolves a DATA hint or delegates to the F7-supplied [fallbackRouter].
     * Never returns forwarding targets when the hop budget is exhausted.
     */
    fun resolveDataNextHops(
        request: F8DataHintRequest,
        fallbackRouter: F8FallbackRouter,
    ): F8NextHopResolution = resolveWithFallback(
        lookupDataHint(request),
        request.excludedNeighbours,
        request.remainingHops,
        fallbackRouter,
    )

    /**
     * Invalidates all cached reverse-path entries and learned route hints using [neighbourId].
     *
     * Existing retry-bypass entries referencing [neighbourId] are intentionally retained until
     * terminal cleanup ([clearRetryBypass] / confirmed ACK) or [F8Policy.maxRetryBypassTtlMillis]
     * expiry so a flapping link is not immediately reused on the same failed message.
     */
    fun onNeighbourDisconnected(neighbourId: F8NeighbourId) {
        invalidateNeighbour(neighbourId)
    }

    override fun onReceiptTimeout(
        destinationId: F8NodeId,
        messageId: F8MessageId,
        failedNextHop: F8NeighbourId?,
    ) {
        val nowMonotonic = clock.monotonicMillis()
        purgeExpiredBypassesAt(nowMonotonic)

        if (failedNextHop == null) {
            routeHintCache.remove(destinationId)
        } else {
            routeHintCache.removeIfMatches(destinationId, failedNextHop)
        }

        val key = F8RetryKey(destinationId, messageId)
        val existing = retryBypasses.remove(key)
        val updatedNeighbours = existing?.bypassedNeighbours ?: mutableSetOf()
        if (failedNextHop != null) {
            updatedNeighbours.add(failedNextHop)
        }
        val bypassAll = (existing?.bypassAllHints == true) || (failedNextHop == null)

        while (retryBypasses.size >= policy.maxCacheEntries) {
            val oldestKey = retryBypasses.keys.firstOrNull() ?: break
            retryBypasses.remove(oldestKey)
        }

        retryBypasses[key] = RetryBypassEntry(
            bypassAllHints = bypassAll,
            bypassedNeighbours = updatedNeighbours,
            expiresAtMonotonicMillis = F8TimeMath.safeAddMillis(nowMonotonic, policy.maxRetryBypassTtlMillis),
        )
    }

    override fun clearRetryBypass(destinationId: F8NodeId, messageId: F8MessageId) {
        purgeExpiredBypassesAt(clock.monotonicMillis())
        retryBypasses.remove(F8RetryKey(destinationId, messageId))
    }

    /** Purges expired entries across all F8-managed tables. */
    fun purgeExpired() {
        reversePathCache.purgeExpired()
        routeHintCache.purgeExpired()
        purgeExpiredBypassesAt(clock.monotonicMillis())
    }

    /** Returns aggregate, redacted entry counts for diagnostics. */
    fun diagnostics(): F8Diagnostics {
        purgeExpired()
        return F8Diagnostics(
            reversePathCount = reversePathCache.size,
            routeHintCount = routeHintCache.size,
            retryBypassCount = retryBypasses.size,
        )
    }

    private fun hasUsableDirectLink(
        destinationId: F8NodeId,
        incomingNeighbour: F8NeighbourId?,
        excludedNeighbours: Set<F8NeighbourId>,
    ): Boolean {
        val directLink = directPeerLookup.directLinkTo(destinationId) ?: return false
        if (directLink == incomingNeighbour || directLink in excludedNeighbours) {
            return false
        }
        return when (neighbourEligibility.statusOf(directLink)) {
            F8NeighbourStatus.ELIGIBLE -> true
            F8NeighbourStatus.DISCONNECTED -> {
                invalidateNeighbour(directLink)
                false
            }
            F8NeighbourStatus.CONGESTED,
            F8NeighbourStatus.STALE,
            F8NeighbourStatus.INELIGIBLE,
            -> false
        }
    }

    private fun checkEligibility(
        candidate: F8NeighbourId,
        source: F8HintSource,
    ): F8HintResult = when (neighbourEligibility.statusOf(candidate)) {
        F8NeighbourStatus.ELIGIBLE -> F8HintResult.UseHint(candidate, source)
        F8NeighbourStatus.DISCONNECTED -> {
            invalidateNeighbour(candidate)
            F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_DISCONNECTED)
        }
        F8NeighbourStatus.CONGESTED -> F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_CONGESTED)
        F8NeighbourStatus.STALE -> F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_STALE)
        F8NeighbourStatus.INELIGIBLE -> F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_INELIGIBLE)
    }

    private fun resolveWithFallback(
        hintResult: F8HintResult,
        excludedNeighbours: Set<F8NeighbourId>,
        remainingHops: Int,
        fallbackRouter: F8FallbackRouter,
    ): F8NextHopResolution = when (hintResult) {
        is F8HintResult.UseHint -> F8NextHopResolution.Hinted(hintResult.nextHop, hintResult.source)
        is F8HintResult.Fallback -> {
            if (hintResult.reason == F8FallbackReason.HOP_BUDGET_EXHAUSTED ||
                hintResult.reason == F8FallbackReason.DIRECT_LINK_PREFERRED
            ) {
                F8NextHopResolution.Stop(hintResult.reason)
            } else {
                F8NextHopResolution.Fallback(
                    targets = fallbackRouter.selectFallback(excludedNeighbours, remainingHops),
                    reason = hintResult.reason,
                )
            }
        }
    }

    private fun invalidateNeighbour(neighbourId: F8NeighbourId) {
        reversePathCache.invalidateNeighbour(neighbourId)
        routeHintCache.invalidateNeighbour(neighbourId)
    }

    private fun purgeExpiredBypassesAt(nowMonotonic: Long) {
        val iterator = retryBypasses.entries.iterator()
        while (iterator.hasNext()) {
            if (nowMonotonic >= iterator.next().value.expiresAtMonotonicMillis) {
                iterator.remove()
            }
        }
    }
}
