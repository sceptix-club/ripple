package com.example.ripple.mesh.outbox

/**
 * Shared, portable F9 policy, expiry, capacity, and ordering rules.
 *
 * Designed to be reused directly by future SQLite-backed [OutboxStore]
 * implementations and test doubles so validation semantics remain consistent.
 */
object OutboxRules {
    private const val MILLIS_PER_SECOND: Long = 1_000L
    private const val MAX_EPOCH_SECONDS: Long = Long.MAX_VALUE / MILLIS_PER_SECOND
    private const val MIN_EPOCH_SECONDS: Long = Long.MIN_VALUE / MILLIS_PER_SECOND

    /** Returns `true` when `nowEpochMillis >= expiresAtEpochSeconds` (overflow-safe). */
    fun isExpired(expiresAtEpochSeconds: Long, nowEpochMillis: Long): Boolean {
        val expiresAtEpochMillis = when {
            expiresAtEpochSeconds > MAX_EPOCH_SECONDS -> return false
            expiresAtEpochSeconds < MIN_EPOCH_SECONDS -> return true
            else -> expiresAtEpochSeconds * MILLIS_PER_SECOND
        }
        return nowEpochMillis >= expiresAtEpochMillis
    }

    /**
     * Resolves the terminal state when an active entry reaches its deadline:
     * `UNCONFIRMED` if at least one complete outbound write was recorded, otherwise `EXPIRED`.
     */
    fun terminalStateForDeadline(attemptCount: Int): OutboxState =
        if (attemptCount > 0) OutboxState.UNCONFIRMED else OutboxState.EXPIRED

    /**
     * Formats a store-owned claim token from persisted monotonic [generation] and [sequence].
     * Incrementing `generation` on every startup recovery and `sequence` on every claim
     * guarantees stale pre-restart tokens cannot match post-recovery claims.
     */
    fun formatClaimId(generation: Long, sequence: Long): String {
        require(generation >= 1L) { "generation must be >= 1" }
        require(sequence >= 1L) { "sequence must be >= 1" }
        return "$generation:$sequence"
    }

    /** Validates envelope byte length and packet lifetime (1..[OutboxPolicy.maxLifetimeSeconds]). */
    fun validateRequest(
        request: OutboxEnqueueRequest,
        policy: OutboxPolicy,
    ): OutboxEnqueueResult? {
        val size = request.envelopeSize
        if (size <= 0) {
            return OutboxEnqueueResult.InvalidEnvelope(OutboxInvalidReason.EMPTY_ENVELOPE)
        }
        if (size > policy.maxEnvelopeBytes) {
            return OutboxEnqueueResult.OversizedEnvelope(
                actualBytes = size,
                maxBytes = policy.maxEnvelopeBytes,
            )
        }
        val created = request.createdAtEpochSeconds
        val expires = request.expiresAtEpochSeconds
        if (expires <= created) {
            return OutboxEnqueueResult.InvalidEnvelope(OutboxInvalidReason.INVALID_LIFETIME)
        }
        if (created <= Long.MAX_VALUE - policy.maxLifetimeSeconds &&
            expires > created + policy.maxLifetimeSeconds
        ) {
            return OutboxEnqueueResult.InvalidEnvelope(OutboxInvalidReason.INVALID_LIFETIME)
        }
        return null
    }

    /** Checks whether adding [envelopeBytes] respects both entry count and total byte limits. */
    fun canFit(
        currentEntries: Int,
        currentBytes: Long,
        envelopeBytes: Int,
        policy: OutboxPolicy,
    ): Boolean {
        if (envelopeBytes <= 0 || currentEntries < 0 || currentBytes < 0L) return false
        if (currentEntries >= policy.maxEntries) return false
        val required = envelopeBytes.toLong()
        if (required > policy.maxTotalBytes) return false
        if (currentBytes > policy.maxTotalBytes - required) return false
        return true
    }

    /** Returns `true` when an active entry is unclaimed and its retry timestamp is due. */
    fun isDue(entry: OutboxEntry, nowEpochMillis: Long): Boolean =
        !entry.state.isTerminal &&
            entry.claim == null &&
            nowEpochMillis >= entry.nextRetryAtEpochMillis

    /** Deterministic due-claim ordering: earliest retry time, earliest deadline, FIFO sequence. */
    val claimOrderComparator: Comparator<OutboxEntry> =
        compareBy<OutboxEntry>(
            { it.nextRetryAtEpochMillis },
            { it.expiresAtEpochSeconds },
            { it.sequence },
        )
}
