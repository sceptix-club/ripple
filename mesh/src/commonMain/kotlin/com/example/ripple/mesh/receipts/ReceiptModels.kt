package com.example.ripple.mesh.receipts

/**
 * Immutable, value-equal wrapper for a node identifier in F10.
 *
 * F10-owned integration boundary type (not a final shared cross-team API).
 * Defensively copies bytes on construction and on [toByteArray].
 * Expected F6 wire mapping: 16-byte `sourceId` / `destinationId`.
 */
class F10NodeId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Node ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    val size: Int get() = bytes.size
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F10NodeId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F10NodeId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Immutable, value-equal wrapper for a message identifier in F10.
 *
 * F10-owned integration boundary type (not a final shared cross-team API).
 * Defensively copies bytes on construction and on [toByteArray].
 * Expected F6 wire mapping: 16-byte `messageId`.
 */
class F10MessageId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Message ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    val size: Int get() = bytes.size
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F10MessageId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F10MessageId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Immutable, value-equal wrapper for a per-round / per-ACK attempt identifier in F10.
 *
 * F10-owned integration boundary type (not a final shared cross-team API).
 * Expected F6 wire mapping: 16-byte `attemptId`.
 */
class F10AttemptId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Attempt ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    val size: Int get() = bytes.size
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F10AttemptId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F10AttemptId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/** Outgoing send identity: `(sourceId, destinationId, messageId)`. */
data class F10SendKey(
    val sourceId: F10NodeId,
    val destinationId: F10NodeId,
    val messageId: F10MessageId,
)

/** Recipient durable deduplication key: `(sourceId, messageId)`. */
data class F10DeliveryKey(
    val sourceId: F10NodeId,
    val messageId: F10MessageId,
)

/** Routed packet kind handled by F10. */
enum class F10PacketKind {
    DATA,
    ACK,
}

/** Lifecycle states for a local outbound send (matching `mesh/AGENTS.md`). */
enum class F10DeliveryState(val isTerminal: Boolean) {
    QUEUED(isTerminal = false),
    AWAITING_ACK(isTerminal = false),
    DELIVERED(isTerminal = true),
    UNCONFIRMED(isTerminal = true),
    EXPIRED(isTerminal = true),
    CANCELLED(isTerminal = true),
}

/**
 * Policy defaults for F10 matching `mesh/AGENTS.md`:
 * - Retry delays: 15s, 30s, 60s
 * - Total sends: 4 (then listen for receipts until expiry)
 * - Max hops: 4, max lifetime: 600s
 */
data class F10Policy(
    val retryDelaysMillis: List<Long> = DEFAULT_RETRY_DELAYS_MILLIS,
    val maxAttempts: Int = DEFAULT_MAX_ATTEMPTS,
    val maxHops: Int = DEFAULT_MAX_HOPS,
    val maxLifetimeSeconds: Long = DEFAULT_MAX_LIFETIME_SECONDS,
) {
    init {
        require(maxAttempts == DEFAULT_MAX_ATTEMPTS) {
            "maxAttempts must be $DEFAULT_MAX_ATTEMPTS"
        }
        require(retryDelaysMillis == DEFAULT_RETRY_DELAYS_MILLIS) {
            "retryDelaysMillis must match the F10 schedule $DEFAULT_RETRY_DELAYS_MILLIS"
        }
        require(maxHops in 1..DEFAULT_MAX_HOPS) {
            "maxHops must be in 1..$DEFAULT_MAX_HOPS"
        }
        require(maxLifetimeSeconds in 1L..DEFAULT_MAX_LIFETIME_SECONDS) {
            "maxLifetimeSeconds must be in 1..$DEFAULT_MAX_LIFETIME_SECONDS"
        }
    }

    companion object {
        val DEFAULT_RETRY_DELAYS_MILLIS: List<Long> = listOf(15_000L, 30_000L, 60_000L)
        const val DEFAULT_MAX_ATTEMPTS: Int = 4
        const val DEFAULT_MAX_HOPS: Int = 4
        const val DEFAULT_MAX_LIFETIME_SECONDS: Long = 600L
    }
}

/** Time source for F10. Uses monotonic time for retry timers and epoch time for packet expiry. */
interface F10Clock {
    fun monotonicMillis(): Long
    fun epochMillis(): Long
}

/** Generates a fresh [F10AttemptId] for each outbound round or generated ACK. */
fun interface F10AttemptIdGenerator {
    fun nextAttemptId(): F10AttemptId
}

/** Decoded inbound DATA or ACK packet supplied by future F6/F7 adapters. */
class F10InboundPacket(
    val kind: F10PacketKind,
    val sourceId: F10NodeId,
    val destinationId: F10NodeId,
    val messageId: F10MessageId,
    val attemptId: F10AttemptId,
    val createdAtEpochSeconds: Long,
    val expiresAtEpochSeconds: Long,
    val hopsLeft: Int,
    protectedPayload: ByteArray,
    val incomingNeighbourId: F10NodeId? = null,
) {
    private val payload: ByteArray = protectedPayload.copyOf()

    val payloadSize: Int get() = payload.size
    fun protectedPayload(): ByteArray = payload.copyOf()
}

/** Outbound protected ACK generated by F10 for F7 forwarding. */
class F10OutboundAck(
    val sourceId: F10NodeId,
    val destinationId: F10NodeId,
    val messageId: F10MessageId,
    val attemptId: F10AttemptId,
    val createdAtEpochSeconds: Long,
    val expiresAtEpochSeconds: Long,
    val hopsLeft: Int,
    protectedPayload: ByteArray,
) {
    private val payload: ByteArray = protectedPayload.copyOf()

    val payloadSize: Int get() = payload.size
    fun protectedPayload(): ByteArray = payload.copyOf()
}

/** Descriptor returned by [DeliveryReceiptCoordinator.pollDueRounds] for F7 to transmit. */
data class F10DispatchRound(
    val key: F10SendKey,
    val attemptId: F10AttemptId,
    val roundNumber: Int,
    val expiresAtEpochSeconds: Long,
)

/** Outcome returned by [F10DeliverySink.accept]. */
enum class F10SinkOutcome {
    ACCEPTED,
    ALREADY_ACCEPTED,
    REJECTED,
    STORAGE_FAILED,
}

/**
 * F10-owned boundary matching `DeliverySink` in `mesh/AGENTS.md`.
 * Production implementations must durably deduplicate `(sourceId, messageId)` through
 * packet expiry, including across process restarts.
 */
fun interface F10DeliverySink {
    fun accept(
        key: F10DeliveryKey,
        protectedPayload: ByteArray,
        expiresAtEpochSeconds: Long,
    ): F10SinkOutcome
}

/**
 * F10-owned boundary for envelope verification and protected delivery receipt
 * creation/verification (to be backed by Security's `IdentityPort` / `RippleCrypto`).
 */
interface F10ReceiptCrypto {
    fun verifyEnvelope(packet: F10InboundPacket): Boolean

    fun createProtectedReceipt(
        ackSourceId: F10NodeId,
        ackDestinationId: F10NodeId,
        messageId: F10MessageId,
        createdAtEpochSeconds: Long,
        expiresAtEpochSeconds: Long,
    ): ByteArray?

    fun verifyReceipt(
        packet: F10InboundPacket,
        expectedSender: F10NodeId,
        expectedReceiver: F10NodeId,
        expectedMessageId: F10MessageId,
    ): Boolean
}

/**
 * Minimal optional feedback hook for future wiring to F8 without duplicating F8 contracts.
 */
interface F10RouteFeedback {
    fun onVerifiedMatchingAck(
        senderId: F10NodeId,
        messageId: F10MessageId,
        incomingNeighbourId: F10NodeId?,
    ) = Unit

    fun onReceiptTimeout(
        destinationId: F10NodeId,
        messageId: F10MessageId,
        failedNextHop: F10NodeId?,
    ) = Unit

    fun clearRetryBypass(
        destinationId: F10NodeId,
        messageId: F10MessageId,
    ) = Unit

    companion object {
        val NO_OP: F10RouteFeedback = object : F10RouteFeedback {}
    }
}

/**
 * Minimal optional persistence hook for future wiring to F9 without copying `OutboxStore`.
 */
interface F10OutboxHook {
    fun onAttemptRecorded(
        key: F10SendKey,
        attemptCount: Int,
        nextRetryAtEpochMillis: Long,
    ) = Unit

    fun onRoundReleased(key: F10SendKey) = Unit

    fun onTerminal(
        key: F10SendKey,
        state: F10DeliveryState,
        attemptCount: Int,
        terminatedAtEpochMillis: Long,
    ) = Unit

    companion object {
        val NO_OP: F10OutboxHook = object : F10OutboxHook {}
    }
}

/** Delivery lifecycle event emitted for app/state observers. */
data class F10DeliveryEvent(
    val key: F10SendKey,
    val state: F10DeliveryState,
    val attemptCount: Int,
    val atEpochMillis: Long,
)

/** Diagnostic-only events; never indicate end-to-end delivery confirmation. */
sealed interface F10DiagnosticEvent {
    data class LinkWriteCompleted(val key: F10SendKey, val attemptId: F10AttemptId) : F10DiagnosticEvent
    data class RelayEnqueued(val key: F10SendKey, val attemptId: F10AttemptId) : F10DiagnosticEvent
    data class DuplicateAckIgnored(val messageId: F10MessageId) : F10DiagnosticEvent
    data class LateAckIgnored(val messageId: F10MessageId) : F10DiagnosticEvent
    data class WrongSenderAckRejected(val messageId: F10MessageId) : F10DiagnosticEvent
    data class UnverifiedAckRejected(val messageId: F10MessageId) : F10DiagnosticEvent
}

/** Observer receiving delivery events separately from diagnostic-only events. */
interface F10EventListener {
    fun onDeliveryEvent(event: F10DeliveryEvent) = Unit
    fun onDiagnosticEvent(event: F10DiagnosticEvent) = Unit

    companion object {
        val NO_OP: F10EventListener = object : F10EventListener {}
    }
}

/** Immutable snapshot of a tracked outbound send. */
data class F10SendSnapshot(
    val key: F10SendKey,
    val state: F10DeliveryState,
    val attemptCount: Int,
    val expiresAtEpochSeconds: Long,
    val listenOnly: Boolean,
)

/** Outcome of registering an outgoing send. */
enum class F10RegisterResult {
    REGISTERED,
    REJECTED_NOT_ORIGIN,
    REJECTED_INVALID_LIFETIME,
    REJECTED_EXPIRED,
    REJECTED_DUPLICATE,
}

/** Outcome of cancelling a send. */
sealed interface F10CancelResult {
    data object Cancelled : F10CancelResult
    data object NotFound : F10CancelResult
    data class AlreadyTerminal(val state: F10DeliveryState) : F10CancelResult
}

/** Outcome of processing an inbound DATA packet. */
sealed interface F10InboundDataResult {
    data class AckReady(val ack: F10OutboundAck, val duplicateDelivery: Boolean) : F10InboundDataResult
    data object IgnoredAckPacket : F10InboundDataResult
    data object IgnoredNotForLocal : F10InboundDataResult
    data object RejectedInvalidHops : F10InboundDataResult
    data object RejectedExpired : F10InboundDataResult
    data object RejectedUnverified : F10InboundDataResult
    data object NoAckRejected : F10InboundDataResult
    data object NoAckStorageFailed : F10InboundDataResult
    data object NoAckReceiptCreationFailed : F10InboundDataResult
}

/** Outcome of processing an inbound ACK packet at the origin. */
sealed interface F10InboundAckResult {
    data class Confirmed(val key: F10SendKey, val attemptCount: Int) : F10InboundAckResult
    data object IgnoredNotAck : F10InboundAckResult
    data object IgnoredNotForLocal : F10InboundAckResult
    data object IgnoredUnknownMessage : F10InboundAckResult
    data class IgnoredAlreadyTerminal(val state: F10DeliveryState) : F10InboundAckResult
    data object IgnoredLate : F10InboundAckResult
    data object RejectedInvalidHops : F10InboundAckResult
    data object RejectedWrongSender : F10InboundAckResult
    data object RejectedUnverified : F10InboundAckResult
}
