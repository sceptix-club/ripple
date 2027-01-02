package com.example.ripple.mesh.outbox

/**
 * Immutable, value-equal wrapper for a node identifier in F9 outbox entries.
 *
 * F9-owned portable contract type (not a final shared cross-team API).
 * Defensively copies bytes on construction and on [toByteArray].
 * Expected F6 wire mapping: 16-byte `sourceId` / `destinationId`.
 */
class OutboxNodeId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Node ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    val size: Int
        get() = bytes.size

    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is OutboxNodeId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "OutboxNodeId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Immutable, value-equal wrapper for a message identifier in F9 outbox entries.
 *
 * F9-owned portable contract type (not a final shared cross-team API).
 * Defensively copies bytes on construction and on [toByteArray].
 * Expected F6 wire mapping: 16-byte `messageId`.
 */
class OutboxMessageId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Message ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    val size: Int
        get() = bytes.size

    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is OutboxMessageId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "OutboxMessageId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/** Unique idempotency key for an outbound local envelope: `(sourceId, destinationId, messageId)`. */
data class OutboxKey(
    val sourceId: OutboxNodeId,
    val destinationId: OutboxNodeId,
    val messageId: OutboxMessageId,
)

/** Send states defined by the mesh specification. */
enum class OutboxState(val isTerminal: Boolean) {
    /** Pending envelope committed locally, no completed outbound write yet. */
    QUEUED(isTerminal = false),

    /** At least one complete outbound frame written; waiting for verified receipt. */
    AWAITING_ACK(isTerminal = false),

    /** Verified receipt received from intended destination; pending bytes removed. */
    DELIVERED(isTerminal = true),

    /** Deadline reached after at least one completed write; pending bytes removed. */
    UNCONFIRMED(isTerminal = true),

    /** Deadline reached without any completed write; pending bytes removed. */
    EXPIRED(isTerminal = true),

    /** Pending local transmission cancelled; pending bytes removed. */
    CANCELLED(isTerminal = true),
}

/**
 * Capacity, envelope, and lifetime bounds for F9.
 *
 * Defaults match `mesh/AGENTS.md`:
 * - 200 active entries max
 * - 1 MiB (1,048,576 bytes) active pending bytes max
 * - 8,117 bytes max sealed envelope size (F6 `protectedPayload` limit)
 * - 600 seconds max packet lifetime (F6 `createdAt`..`expiresAt` limit)
 */
data class OutboxPolicy(
    val maxEntries: Int = DEFAULT_MAX_ENTRIES,
    val maxTotalBytes: Long = DEFAULT_MAX_TOTAL_BYTES,
    val maxEnvelopeBytes: Int = DEFAULT_MAX_ENVELOPE_BYTES,
    val maxLifetimeSeconds: Long = DEFAULT_MAX_LIFETIME_SECONDS,
) {
    init {
        require(maxEntries in 1..DEFAULT_MAX_ENTRIES) {
            "maxEntries must be in 1..$DEFAULT_MAX_ENTRIES"
        }
        require(maxTotalBytes in 1L..DEFAULT_MAX_TOTAL_BYTES) {
            "maxTotalBytes must be in 1..$DEFAULT_MAX_TOTAL_BYTES"
        }
        require(maxEnvelopeBytes in 1..DEFAULT_MAX_ENVELOPE_BYTES) {
            "maxEnvelopeBytes must be in 1..$DEFAULT_MAX_ENVELOPE_BYTES"
        }
        require(maxEnvelopeBytes.toLong() <= maxTotalBytes) {
            "maxEnvelopeBytes must not exceed maxTotalBytes"
        }
        require(maxLifetimeSeconds in 1L..DEFAULT_MAX_LIFETIME_SECONDS) {
            "maxLifetimeSeconds must be in 1..$DEFAULT_MAX_LIFETIME_SECONDS"
        }
    }

    companion object {
        const val DEFAULT_MAX_ENTRIES: Int = 200
        const val DEFAULT_MAX_TOTAL_BYTES: Long = 1_048_576L
        const val DEFAULT_MAX_ENVELOPE_BYTES: Int = 8_117
        const val DEFAULT_MAX_LIFETIME_SECONDS: Long = 600L
    }
}

/** Persisted ownership marker for an active claimed entry awaiting F10 send execution. */
data class OutboxClaim(
    val claimId: String,
    val claimedAtEpochMillis: Long,
) {
    init {
        require(claimId.isNotBlank()) { "claimId must not be blank" }
    }
}

/** Request to commit a local sealed envelope into the outbox. */
class OutboxEnqueueRequest(
    val key: OutboxKey,
    envelopeBytes: ByteArray,
    val createdAtEpochSeconds: Long,
    val expiresAtEpochSeconds: Long,
    val firstAttemptAtEpochMillis: Long,
) {
    private val bytes: ByteArray = envelopeBytes.copyOf()

    val envelopeSize: Int
        get() = bytes.size

    fun envelopeBytes(): ByteArray = bytes.copyOf()
}

/** Snapshot of an active pending outbox entry with defensively copied payload bytes. */
class OutboxEntry(
    val key: OutboxKey,
    envelopeBytes: ByteArray,
    val createdAtEpochSeconds: Long,
    val expiresAtEpochSeconds: Long,
    val attemptCount: Int,
    val state: OutboxState,
    val nextRetryAtEpochMillis: Long,
    val claim: OutboxClaim?,
    val sequence: Long,
) {
    private val bytes: ByteArray = envelopeBytes.copyOf()

    init {
        require(!state.isTerminal) { "OutboxEntry must represent an active state, got $state" }
        require(attemptCount >= 0) { "attemptCount must be non-negative" }
        require(sequence >= 0L) { "sequence must be non-negative" }
    }

    val envelopeSize: Int
        get() = bytes.size

    fun envelopeBytes(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is OutboxEntry) return false
        return key == other.key &&
            bytes.contentEquals(other.bytes) &&
            createdAtEpochSeconds == other.createdAtEpochSeconds &&
            expiresAtEpochSeconds == other.expiresAtEpochSeconds &&
            attemptCount == other.attemptCount &&
            state == other.state &&
            nextRetryAtEpochMillis == other.nextRetryAtEpochMillis &&
            claim == other.claim &&
            sequence == other.sequence
    }

    override fun hashCode(): Int {
        var result = key.hashCode()
        result = 31 * result + bytes.contentHashCode()
        result = 31 * result + createdAtEpochSeconds.hashCode()
        result = 31 * result + expiresAtEpochSeconds.hashCode()
        result = 31 * result + attemptCount
        result = 31 * result + state.hashCode()
        result = 31 * result + nextRetryAtEpochMillis.hashCode()
        result = 31 * result + (claim?.hashCode() ?: 0)
        result = 31 * result + sequence.hashCode()
        return result
    }

    override fun toString(): String =
        "OutboxEntry(state=$state, attempts=$attemptCount, bytes=${bytes.size}, claimed=${claim != null}, seq=$sequence)"
}

/** Terminal outcome retained without pending payload bytes. */
data class OutboxTerminalRecord(
    val key: OutboxKey,
    val state: OutboxState,
    val createdAtEpochSeconds: Long,
    val expiresAtEpochSeconds: Long,
    val attemptCount: Int,
    val terminatedAtEpochMillis: Long,
) {
    init {
        require(state.isTerminal) { "OutboxTerminalRecord must hold a terminal state, got $state" }
        require(attemptCount >= 0) { "attemptCount must be non-negative" }
    }
}

/** Current active outbox capacity consumption (excludes terminal records with removed bytes). */
data class OutboxUsage(
    val entryCount: Int,
    val totalBytes: Long,
)

/** Summary returned by [OutboxStore.recoverOnStartup]. */
data class OutboxRecoveryReport(
    val restoredActiveCount: Int,
    val recoveredClaimCount: Int,
    val expiredCount: Int,
    val unconfirmedCount: Int,
)

/** Summary returned by [OutboxStore.purgeExpired]. */
data class OutboxPurgeReport(
    val expiredCount: Int,
    val unconfirmedCount: Int,
)

/** Reason an envelope failed pre-enqueue validation. */
enum class OutboxInvalidReason {
    EMPTY_ENVELOPE,
    INVALID_LIFETIME,
}

/** Outcome of [OutboxStore.enqueue]. */
sealed interface OutboxEnqueueResult {
    data class Enqueued(val entry: OutboxEntry) : OutboxEnqueueResult
    data class Duplicate(val existing: OutboxEntry) : OutboxEnqueueResult
    data class AlreadyTerminal(val record: OutboxTerminalRecord) : OutboxEnqueueResult
    data object Expired : OutboxEnqueueResult
    data class InvalidEnvelope(val reason: OutboxInvalidReason) : OutboxEnqueueResult
    data class OversizedEnvelope(val actualBytes: Int, val maxBytes: Int) : OutboxEnqueueResult
    data class QueueFull(
        val currentEntries: Int,
        val currentBytes: Long,
        val requiredBytes: Int,
        val maxEntries: Int,
        val maxTotalBytes: Long,
    ) : OutboxEnqueueResult
}

/** Outcome of [OutboxStore.recordAttempt]. */
sealed interface OutboxAttemptResult {
    data class Updated(val entry: OutboxEntry) : OutboxAttemptResult
    data object NotFound : OutboxAttemptResult
    data class AlreadyTerminal(val record: OutboxTerminalRecord) : OutboxAttemptResult
    data object ClaimMismatch : OutboxAttemptResult
    data class ExpiredAsUnconfirmed(val record: OutboxTerminalRecord) : OutboxAttemptResult
    data class InvalidRetryTime(val nextRetryAtEpochMillis: Long, val nowEpochMillis: Long) : OutboxAttemptResult
    data object AttemptLimitOverflow : OutboxAttemptResult
}

/** Outcome of [OutboxStore.releaseClaim]. */
sealed interface OutboxReleaseResult {
    data class Released(val entry: OutboxEntry) : OutboxReleaseResult
    data object NotFound : OutboxReleaseResult
    data class AlreadyTerminal(val record: OutboxTerminalRecord) : OutboxReleaseResult
    data object ClaimMismatch : OutboxReleaseResult
}

/** Outcome of [OutboxStore.markDelivered] or [OutboxStore.markCancelled]. */
sealed interface OutboxTerminalResult {
    data class Transitioned(val record: OutboxTerminalRecord, val removedBytes: Int) : OutboxTerminalResult
    data object NotFound : OutboxTerminalResult
    data class AlreadyTerminal(val record: OutboxTerminalRecord) : OutboxTerminalResult
}
