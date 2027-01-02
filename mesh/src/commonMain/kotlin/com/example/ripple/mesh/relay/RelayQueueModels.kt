package com.example.ripple.mesh.relay

/** Kind of packet eligible for temporary store-and-forward holding. */
enum class RelayPacketKind {
    DATA,
    ACK,
}

/**
 * Capacity and holding-window bounds for F11.
 *
 * Defaults match `mesh/AGENTS.md`:
 * - 64 frames and 256 KiB (262,144 bytes) total per node
 * - 8 frames and 32 KiB (32,768 bytes) reserved for ACKs (so DATA max is 56 frames / 224 KiB)
 * - 120 seconds maximum hold duration
 * - 4 hops maximum (F6/F7 hop budget)
 */
data class RelayQueuePolicy(
    val maxFrames: Int = DEFAULT_MAX_FRAMES,
    val maxBytes: Long = DEFAULT_MAX_BYTES,
    val reservedAckFrames: Int = DEFAULT_RESERVED_ACK_FRAMES,
    val reservedAckBytes: Long = DEFAULT_RESERVED_ACK_BYTES,
    val maxHoldMillis: Long = DEFAULT_MAX_HOLD_MILLIS,
    val maxHops: Int = DEFAULT_MAX_HOPS,
) {
    init {
        require(maxFrames in 1..DEFAULT_MAX_FRAMES) {
            "maxFrames must be in 1..$DEFAULT_MAX_FRAMES"
        }
        require(maxBytes in 1L..DEFAULT_MAX_BYTES) {
            "maxBytes must be in 1..$DEFAULT_MAX_BYTES"
        }
        require(reservedAckFrames in 0 until maxFrames) {
            "reservedAckFrames must be in 0 until maxFrames"
        }
        require(reservedAckBytes in 0L until maxBytes) {
            "reservedAckBytes must be in 0 until maxBytes"
        }
        require(maxHoldMillis in 1L..DEFAULT_MAX_HOLD_MILLIS) {
            "maxHoldMillis must be in 1..$DEFAULT_MAX_HOLD_MILLIS"
        }
        require(maxHops in 1..DEFAULT_MAX_HOPS) {
            "maxHops must be in 1..$DEFAULT_MAX_HOPS"
        }
    }

    val maxDataFrames: Int
        get() = maxFrames - reservedAckFrames

    val maxDataBytes: Long
        get() = maxBytes - reservedAckBytes

    companion object {
        const val DEFAULT_MAX_FRAMES: Int = 64
        const val DEFAULT_MAX_BYTES: Long = 262_144L
        const val DEFAULT_RESERVED_ACK_FRAMES: Int = 8
        const val DEFAULT_RESERVED_ACK_BYTES: Long = 32_768L
        const val DEFAULT_MAX_HOLD_MILLIS: Long = 120_000L
        const val DEFAULT_MAX_HOPS: Int = 4
    }
}

/**
 * Time source used by F11.
 *
 * F11-owned integration boundary (not a final shared cross-team API).
 * Holding windows are pinned to [monotonicMillis]; packet remaining lifetime
 * is computed once at enqueue from packet UTC epoch expiry against [epochMillis].
 */
interface RelayClock {
    fun monotonicMillis(): Long
    fun epochMillis(): Long
}

/**
 * Request to retain a forwardable DATA copy or pending ACK when no eligible link exists.
 *
 * [forwardingHandle] is an opaque token owned by the future F7 router (e.g., `Forwarding`)
 * so F11 can pin/unpin and rerun forwarding without re-ingesting the packet as a duplicate.
 * [frameBytes] is defensively copied on construction and on [frameBytes].
 */
class RelayHoldRequest(
    val forwardingHandle: Any,
    val kind: RelayPacketKind,
    frameBytes: ByteArray,
    val hopsLeft: Int,
    val expiresAtEpochSeconds: Long,
    val isLocalOrigin: Boolean = false,
) {
    private val bytes: ByteArray = frameBytes.copyOf()

    val frameSize: Int
        get() = bytes.size

    fun frameBytes(): ByteArray = bytes.copyOf()

    override fun toString(): String =
        "RelayHoldRequest(kind=$kind, bytes=${bytes.size}, hopsLeft=$hopsLeft, local=$isLocalOrigin)"
}

/**
 * Read-only snapshot of a retained queue entry delivered to [RelayForwarder.retry].
 *
 * Defensively copies retained bytes on construction and on [frameBytes].
 */
class RelayEntry(
    val sequence: Long,
    val forwardingHandle: Any,
    val kind: RelayPacketKind,
    frameBytes: ByteArray,
    val hopsLeft: Int,
    val expiresAtEpochSeconds: Long,
    val expiresAtMonotonicMillis: Long,
    val isLocalOrigin: Boolean,
) {
    private val bytes: ByteArray = frameBytes.copyOf()

    val frameSize: Int
        get() = bytes.size

    fun frameBytes(): ByteArray = bytes.copyOf()

    override fun toString(): String =
        "RelayEntry(seq=$sequence, kind=$kind, bytes=${bytes.size}, hopsLeft=$hopsLeft, local=$isLocalOrigin)"
}

/** Redacted reason a hold request was rejected. */
enum class RelayDropReason {
    INVALID_FRAME,
    INVALID_HOPS,
    HOP_LIMIT,
    EXPIRED,
    OVERSIZED_FRAME,
    DATA_SLOT_LIMIT,
    DATA_BYTE_LIMIT,
    CAPACITY_TOTAL_FRAMES,
    CAPACITY_TOTAL_BYTES,
    DUPLICATE_HANDLE,
}

/** Outcome of attempting to enqueue a packet into [RelayQueue]. */
sealed interface RelayEnqueueResult {
    data class Enqueued(val entry: RelayEntry) : RelayEnqueueResult
    data class Rejected(val reason: RelayDropReason) : RelayEnqueueResult
}

/** Outcome returned by [RelayForwarder.retry] for a retained packet copy. */
enum class RelayForwardOutcome {
    /** Handoff succeeded; remove entry and unpin handle. */
    HANDED_OFF,

    /** Still no eligible link or outbound capacity; keep entry in its FIFO slot. */
    STILL_BLOCKED,

    /** Packet expired before forwarding; remove entry and unpin handle. */
    EXPIRED,

    /** Hop budget exhausted for non-local packet; remove entry and unpin handle. */
    HOP_LIMIT,

    /** Underlying F7 attempt record is no longer active; remove entry and unpin handle. */
    INACTIVE,
}

/**
 * F11-owned boundary for rerunning F7 forwarding on a retained copy without
 * treating it as a newly received duplicate.
 */
fun interface RelayForwarder {
    fun retry(entry: RelayEntry): RelayForwardOutcome
}

/**
 * F11-owned boundary for notifying F7 when a retained forwarding handle should
 * be pinned or unpinned in the duplicate/forwarding history cache.
 */
interface RelayPinListener {
    fun onPinned(forwardingHandle: Any)
    fun onUnpinned(forwardingHandle: Any)

    companion object {
        val NO_OP: RelayPinListener = object : RelayPinListener {
            override fun onPinned(forwardingHandle: Any) = Unit
            override fun onUnpinned(forwardingHandle: Any) = Unit
        }
    }
}

/** Summary of a single topology- or capacity-triggered drain pass. */
data class RelayDrainReport(
    val attempted: Int,
    val handedOff: Int,
    val stillBlocked: Int,
    val expiredRemoved: Int,
    val terminalRemoved: Int,
)

/**
 * Redacted aggregate occupancy and counter snapshot (safe for F14 diagnostics).
 * Contains no payload bytes, peer IDs, message IDs, or forwarding handles.
 */
data class RelayCounters(
    val currentTotalFrames: Int,
    val currentTotalBytes: Long,
    val currentDataFrames: Int,
    val currentDataBytes: Long,
    val currentAckFrames: Int,
    val currentAckBytes: Long,
    val enqueuedData: Long,
    val enqueuedAck: Long,
    val handedOffCount: Long,
    val expiredRemovedCount: Long,
    val terminalRemovedCount: Long,
    val sessionClearedCount: Long,
    val rejectedInvalid: Long,
    val rejectedInvalidHops: Long,
    val rejectedHopLimit: Long,
    val rejectedExpired: Long,
    val rejectedOversized: Long,
    val rejectedDataCapacity: Long,
    val rejectedTotalCapacity: Long,
    val rejectedDuplicateHandle: Long,
) {
    val totalRejected: Long
        get() = rejectedInvalid +
            rejectedInvalidHops +
            rejectedHopLimit +
            rejectedExpired +
            rejectedOversized +
            rejectedDataCapacity +
            rejectedTotalCapacity +
            rejectedDuplicateHandle
}
