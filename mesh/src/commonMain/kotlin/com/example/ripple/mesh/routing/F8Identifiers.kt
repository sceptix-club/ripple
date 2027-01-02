package com.example.ripple.mesh.routing

/**
 * Immutable, value-equal wrapper for a mesh node identifier.
 *
 * F8-owned integration boundary type (not a final shared cross-team API).
 * Bytes are defensively copied on construction and on [toByteArray].
 *
 * Expected F6 wire mapping: 16-byte `sourceId` / `destinationId`.
 */
class F8NodeId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Node ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    /** Size of the underlying identifier in bytes. */
    val size: Int
        get() = bytes.size

    /** Returns a defensive copy of the underlying identifier bytes. */
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F8NodeId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F8NodeId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Immutable, value-equal wrapper for a message identifier.
 *
 * F8-owned integration boundary type (not a final shared cross-team API).
 * Bytes are defensively copied on construction and on [toByteArray].
 *
 * Expected F6 wire mapping: 16-byte `messageId`.
 */
class F8MessageId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Message ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    /** Size of the underlying identifier in bytes. */
    val size: Int
        get() = bytes.size

    /** Returns a defensive copy of the underlying identifier bytes. */
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F8MessageId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F8MessageId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Immutable, value-equal wrapper for an active neighbour/link identifier.
 *
 * F8-owned integration boundary type (not a final shared cross-team API).
 * Bytes are defensively copied on construction and on [toByteArray].
 *
 * Kept distinct from [F8NodeId] so future F5 adapters can supply verified
 * peer IDs or per-link identifiers without rewriting the F8 core.
 */
class F8NeighbourId(rawBytes: ByteArray) {
    private val bytes: ByteArray
    private val cachedHash: Int

    init {
        require(rawBytes.isNotEmpty()) { "Neighbour ID must not be empty" }
        bytes = rawBytes.copyOf()
        cachedHash = bytes.contentHashCode()
    }

    /** Size of the underlying identifier in bytes. */
    val size: Int
        get() = bytes.size

    /** Returns a defensive copy of the underlying identifier bytes. */
    fun toByteArray(): ByteArray = bytes.copyOf()

    override fun equals(other: Any?): Boolean =
        this === other || (other is F8NeighbourId && bytes.contentEquals(other.bytes))

    override fun hashCode(): Int = cachedHash

    override fun toString(): String =
        "F8NeighbourId(len=${bytes.size}, hash=${cachedHash.toUInt().toString(16)})"
}

/**
 * Reverse-path cache key in DATA direction: `(sourceId, destinationId, messageId)`.
 *
 * For an incoming ACK `(ackSource, ackDestination, messageId)`, construct the
 * matching key with [fromAck].
 */
data class F8ReversePathKey(
    val sourceId: F8NodeId,
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
) {
    companion object {
        /** Reverses ACK direction to match the original DATA reverse-path entry. */
        fun fromAck(
            ackSourceId: F8NodeId,
            ackDestinationId: F8NodeId,
            messageId: F8MessageId,
        ): F8ReversePathKey = F8ReversePathKey(
            sourceId = ackDestinationId,
            destinationId = ackSourceId,
            messageId = messageId,
        )
    }
}

/** Key identifying an outgoing message attempt scope for F8 retry hint bypass. */
data class F8RetryKey(
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
)
