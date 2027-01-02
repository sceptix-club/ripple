package com.example.ripple.mesh.routing

/**
 * Configuration bounds for F8 caches and hop enforcement.
 *
 * F8-owned policy. Upper bounds enforce the mesh specification defaults:
 * at most 512 entries per cache, 60-second learned route-hint reuse,
 * 600-second max retry-bypass lifetime (matching F6 max packet lifetime),
 * and 4 hops max. Reverse-path entries follow the original packet's expiry.
 */
data class F8Policy(
    val maxCacheEntries: Int = DEFAULT_MAX_CACHE_ENTRIES,
    val maxRouteTtlMillis: Long = DEFAULT_MAX_ROUTE_TTL_MILLIS,
    val maxRetryBypassTtlMillis: Long = DEFAULT_MAX_RETRY_BYPASS_TTL_MILLIS,
    val maxHops: Int = DEFAULT_MAX_HOPS,
) {
    init {
        require(maxCacheEntries in 1..DEFAULT_MAX_CACHE_ENTRIES) {
            "maxCacheEntries must be in 1..$DEFAULT_MAX_CACHE_ENTRIES"
        }
        require(maxRouteTtlMillis in 1L..DEFAULT_MAX_ROUTE_TTL_MILLIS) {
            "maxRouteTtlMillis must be in 1..$DEFAULT_MAX_ROUTE_TTL_MILLIS"
        }
        require(maxRetryBypassTtlMillis in 1L..DEFAULT_MAX_RETRY_BYPASS_TTL_MILLIS) {
            "maxRetryBypassTtlMillis must be in 1..$DEFAULT_MAX_RETRY_BYPASS_TTL_MILLIS"
        }
        require(maxHops in 1..DEFAULT_MAX_HOPS) {
            "maxHops must be in 1..$DEFAULT_MAX_HOPS"
        }
    }

    companion object {
        const val DEFAULT_MAX_CACHE_ENTRIES: Int = 512
        const val DEFAULT_MAX_ROUTE_TTL_MILLIS: Long = 60_000L
        const val DEFAULT_MAX_RETRY_BYPASS_TTL_MILLIS: Long = 600_000L
        const val DEFAULT_MAX_HOPS: Int = 4
    }
}

/**
 * Time source used by F8.
 *
 * F8-owned integration boundary (not a final shared cross-team API).
 * Local cache expiry uses [monotonicMillis]; packet expiry checks compare
 * packet UTC epoch timestamps against [epochMillis].
 */
interface F8Clock {
    fun monotonicMillis(): Long
    fun epochMillis(): Long
}

/**
 * Eligibility state reported by future F5/F14 adapters for a neighbour.
 *
 * F8-owned integration boundary (not a final shared cross-team API).
 */
enum class F8NeighbourStatus {
    ELIGIBLE,
    DISCONNECTED,
    CONGESTED,
    STALE,
    INELIGIBLE,
}

/**
 * Supplies neighbour eligibility status to F8 before returning a hint.
 *
 * F8-owned integration boundary (to be backed by F5 verified links and
 * optional F14 congestion state).
 */
fun interface F8NeighbourEligibility {
    fun statusOf(neighbourId: F8NeighbourId): F8NeighbourStatus
}

/**
 * Reports the direct verified neighbour/link identifier for a destination, if any.
 *
 * Returning the [F8NeighbourId] (rather than a bare boolean) lets F8 check
 * exclusions, incoming neighbour, and eligibility before preferring the direct link.
 *
 * F8-owned integration boundary (to be backed by F5/F7).
 */
fun interface F8DirectPeerLookup {
    fun directLinkTo(destinationId: F8NodeId): F8NeighbourId?
}

/**
 * Confirms whether an incoming ACK corresponds to an active outgoing send at the origin.
 *
 * F8-owned integration boundary (to be backed by F10 receipt tracking).
 */
fun interface F8PendingSendMatcher {
    fun isAwaitingAck(destinationId: F8NodeId, messageId: F8MessageId): Boolean
}

/**
 * Supplies the eventual F7 fallback next-hop selection strategy when F8 cannot return a hint.
 *
 * F8-owned integration boundary (to be backed by F7 controlled flooding).
 */
fun interface F8FallbackRouter {
    fun selectFallback(excludedNeighbours: Set<F8NeighbourId>, remainingHops: Int): List<F8NeighbourId>
}

/**
 * Retry-timeout notification contract for future F10 integration.
 *
 * F8-owned integration boundary. Intentionally excludes retry scheduling,
 * backoff timers, attempt counting, and ACK generation.
 */
interface F8RetryHintControl {
    /**
     * Invalidates the learned sender hint for [destinationId] (if matching [failedNextHop],
     * or unconditionally if [failedNextHop] is null) and marks [failedNextHop] (or all hints
     * if null) to be bypassed on subsequent retries of [messageId].
     */
    fun onReceiptTimeout(
        destinationId: F8NodeId,
        messageId: F8MessageId,
        failedNextHop: F8NeighbourId? = null,
    )

    /** Removes any stored retry-bypass state once a send reaches a terminal state. */
    fun clearRetryBypass(destinationId: F8NodeId, messageId: F8MessageId)
}

/**
 * Observation of an inbound DATA packet used to learn reverse paths.
 *
 * F8-owned integration boundary mapped from future F6 packet decoding.
 */
data class F8DataObservation(
    val sourceId: F8NodeId,
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
    val incomingNeighbour: F8NeighbourId,
    val expiresAtEpochSeconds: Long,
    val hopsLeft: Int,
)

/**
 * Observation of an inbound ACK packet used to learn sender route hints at the origin.
 *
 * F8-owned integration boundary mapped from future F6 packet decoding and
 * F10/Identity verification.
 */
data class F8AckObservation(
    val sourceId: F8NodeId,
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
    val incomingNeighbour: F8NeighbourId,
    val expiresAtEpochSeconds: Long,
    val hopsLeft: Int,
    val isVerified: Boolean,
)

/**
 * Request to look up a reverse-path hint for an ACK packet.
 *
 * For an ACK originated locally at the DATA destination, leave [incomingNeighbour] null.
 */
data class F8AckHintRequest(
    val ackSourceId: F8NodeId,
    val ackDestinationId: F8NodeId,
    val messageId: F8MessageId,
    val remainingHops: Int,
    val incomingNeighbour: F8NeighbourId? = null,
    val excludedNeighbours: Set<F8NeighbourId> = emptySet(),
)

/**
 * Request to look up a learned route hint for an outgoing or forwarded DATA packet.
 */
data class F8DataHintRequest(
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
    val remainingHops: Int,
    val excludedNeighbours: Set<F8NeighbourId> = emptySet(),
    val bypassRouteHint: Boolean = false,
)

/** Origin of a returned F8 routing hint. */
enum class F8HintSource {
    REVERSE_PATH,
    LEARNED_ROUTE,
}

/** Reason F8 declined to return a routing hint. */
enum class F8FallbackReason {
    NO_HINT,
    HINT_EXPIRED,
    DIRECT_LINK_PREFERRED,
    BYPASSED_FOR_RETRY,
    NEIGHBOUR_EXCLUDED,
    NEIGHBOUR_DISCONNECTED,
    NEIGHBOUR_CONGESTED,
    NEIGHBOUR_STALE,
    NEIGHBOUR_INELIGIBLE,
    HOP_BUDGET_EXHAUSTED,
}

/** Outcome of an F8 routing hint lookup. */
sealed interface F8HintResult {
    data class UseHint(
        val nextHop: F8NeighbourId,
        val source: F8HintSource,
    ) : F8HintResult

    data class Fallback(
        val reason: F8FallbackReason,
    ) : F8HintResult
}

/** Outcome of applying an F8 lookup alongside an F7-supplied fallback strategy. */
sealed interface F8NextHopResolution {
    data class Hinted(
        val nextHop: F8NeighbourId,
        val source: F8HintSource,
    ) : F8NextHopResolution

    data class Fallback(
        val targets: List<F8NeighbourId>,
        val reason: F8FallbackReason,
    ) : F8NextHopResolution

    data class Stop(
        val reason: F8FallbackReason,
    ) : F8NextHopResolution
}

/** Outcome of recording an inbound DATA packet in the reverse-path cache. */
enum class F8ReversePathRecordResult {
    RECORDED,
    DUPLICATE_PRESERVED,
    REJECTED_EXPIRED,
    REJECTED_INVALID_HOPS,
    REJECTED_DISCONNECTED,
}

/** Outcome of evaluating an inbound ACK for origin route learning. */
enum class F8LearnResult {
    LEARNED,
    REJECTED_NOT_ORIGIN,
    REJECTED_UNVERIFIED,
    REJECTED_NOT_MATCHING_PENDING_SEND,
    REJECTED_EXPIRED,
    REJECTED_INVALID_HOPS,
    REJECTED_DISCONNECTED,
    REJECTED_STALE,
    REJECTED_INELIGIBLE,
}

/** Read-only cache occupancy snapshot without raw peer IDs or payloads. */
data class F8Diagnostics(
    val reversePathCount: Int,
    val routeHintCount: Int,
    val retryBypassCount: Int,
)
