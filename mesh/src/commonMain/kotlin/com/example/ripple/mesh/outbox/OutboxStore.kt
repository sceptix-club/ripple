package com.example.ripple.mesh.outbox

/**
 * Portable persistence contract for F9 (Offline Sender Outbox).
 *
 * F9-owned integration boundary (not a final shared cross-team API).
 * Contains no SQLite dependency, platform adapter, retry scheduler, transport call,
 * or ACK lifecycle.
 *
 * Production implementations must execute each operation atomically (e.g., inside a
 * single SQLite transaction) and invoke mutations from a single scheduler or serialized
 * writer. Terminal transitions must commit the terminal state and remove pending payload
 * bytes together.
 */
interface OutboxStore {
    /**
     * Atomically validates and enqueues [request] under `(sourceId, destinationId, messageId)`.
     *
     * Rules:
     * - Rejects empty/invalid lifetimes (outside `1..policy.maxLifetimeSeconds`) and oversized
     *   envelopes (`> policy.maxEnvelopeBytes`) before modifying stored entries.
     * - Idempotent: if an active matching key exists and has already expired at [nowEpochMillis],
     *   settles that entry (`EXPIRED` vs `UNCONFIRMED`, removing its bytes) and returns
     *   [OutboxEnqueueResult.AlreadyTerminal]; otherwise returns [OutboxEnqueueResult.Duplicate].
     *   Returns [OutboxEnqueueResult.AlreadyTerminal] for previously settled keys.
     * - Does not purge unrelated entries when rejecting an invalid, duplicate, terminal, or
     *   already-expired request.
     * - Rejects an already-expired new request with [OutboxEnqueueResult.Expired].
     * - Purges expired active entries before checking the 200-entry and 1 MiB limits for a
     *   new unexpired entry; returns [OutboxEnqueueResult.QueueFull] if it still cannot fit.
     */
    fun enqueue(request: OutboxEnqueueRequest, nowEpochMillis: Long): OutboxEnqueueResult

    /**
     * Purges expired active entries, then atomically claims up to [limit] unclaimed due
     * entries in [OutboxRules.claimOrderComparator] order by persisting a store-generated
     * unique [OutboxClaim].
     *
     * Guarantees:
     * - **Claim uniqueness**: Claim IDs are generated exclusively by the store from persisted
     *   monotonic state (e.g., `(claimGeneration, claimSequence)` via [OutboxRules.formatClaimId]),
     *   so a stale pre-recovery token can never match a post-recovery claim.
     * - **All-or-nothing**: Claim ID generation and uniqueness validation complete before
     *   persisting any claim mutation; if generation/validation fails, no entries in the batch
     *   are left claimed.
     */
    fun claimDue(
        nowEpochMillis: Long,
        limit: Int,
    ): List<OutboxEntry>

    /**
     * Persists completion of the first complete outbound frame for a claimed round:
     * increments `attemptCount`, transitions `QUEUED -> AWAITING_ACK`, stores
     * [nextRetryAtEpochMillis] (must be `>= nowEpochMillis`), and clears the active claim
     * without resetting deadline.
     *
     * If `nowEpochMillis` has already reached the entry's deadline, atomically records
     * `UNCONFIRMED` (since a completed write occurred), removes pending bytes, and returns
     * [OutboxAttemptResult.ExpiredAsUnconfirmed].
     *
     * Returns [OutboxAttemptResult.AttemptLimitOverflow] instead of wrapping `attemptCount`,
     * and [OutboxAttemptResult.InvalidRetryTime] when `nextRetryAtEpochMillis < nowEpochMillis`.
     */
    fun recordAttempt(
        key: OutboxKey,
        claimId: String,
        nextRetryAtEpochMillis: Long,
        nowEpochMillis: Long,
    ): OutboxAttemptResult

    /**
     * Releases an active claim matching [claimId] without incrementing `attemptCount` or
     * changing `state` or `expiresAtEpochSeconds`. Optionally persists [nextRetryAtEpochMillis].
     */
    fun releaseClaim(
        key: OutboxKey,
        claimId: String,
        nextRetryAtEpochMillis: Long? = null,
    ): OutboxReleaseResult

    /**
     * Atomically commits `DELIVERED` and removes pending payload bytes.
     * If the active entry has already reached its deadline at [nowEpochMillis], settles it
     * via [OutboxRules.terminalStateForDeadline], removes pending bytes, and returns
     * [OutboxTerminalResult.AlreadyTerminal].
     */
    fun markDelivered(key: OutboxKey, nowEpochMillis: Long): OutboxTerminalResult

    /**
     * Atomically commits `CANCELLED` and removes pending payload bytes.
     * If the active entry has already reached its deadline at [nowEpochMillis], settles it
     * via [OutboxRules.terminalStateForDeadline], removes pending bytes, and returns
     * [OutboxTerminalResult.AlreadyTerminal].
     */
    fun markCancelled(key: OutboxKey, nowEpochMillis: Long): OutboxTerminalResult

    /**
     * Atomically settles all past-deadline active entries (`EXPIRED` when `attemptCount == 0`,
     * `UNCONFIRMED` when `attemptCount > 0`) and removes their pending payload bytes.
     */
    fun purgeExpired(nowEpochMillis: Long): OutboxPurgeReport

    /**
     * Startup recovery: advances the persisted claim generation so stale pre-restart claim
     * tokens can never match future claims, settles past-deadline active entries (removing
     * their pending bytes), and clears interrupted persisted claims on remaining unexpired
     * active entries without resetting `expiresAtEpochSeconds`, `attemptCount`, `state`, or
     * `nextRetryAtEpochMillis`.
     */
    fun recoverOnStartup(nowEpochMillis: Long): OutboxRecoveryReport

    /** Returns the active entry for [key], or `null` if missing or terminal. */
    fun getActive(key: OutboxKey): OutboxEntry?

    /** Returns the terminal record for [key], or `null` if active or missing. */
    fun getTerminal(key: OutboxKey): OutboxTerminalRecord?

    /** Returns current active entry count and pending payload byte total. */
    fun usage(): OutboxUsage

    /** Returns a snapshot of active entries ordered by [OutboxRules.claimOrderComparator]. */
    fun listActive(): List<OutboxEntry>
}
