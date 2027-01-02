package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi

/**
 * Immutable atomic snapshot of a [NodeByteBudget]'s current usage.
 */
data class NodeByteBudgetSnapshot(
    val dataBytesUsed: Long,
    val controlBytesUsed: Long,
    val maxTotalBytes: Long,
    val reservedControlBytes: Long,
) {
    val maxDataBytes: Long
        get() = maxTotalBytes - reservedControlBytes

    val totalBytesUsed: Long
        get() = dataBytesUsed + controlBytesUsed

    val remainingTotalBytes: Long
        get() = maxTotalBytes - totalBytesUsed

    val remainingDataBytes: Long
        get() = minOf(maxDataBytes - dataBytesUsed, remainingTotalBytes)
}

/**
 * Single-use ownership handle for an admitted outbound byte reservation.
 *
 * Call [release] (or [close]) once the reserved bytes are no longer outstanding.
 * Subsequent or concurrent release calls are safe no-ops returning `false`.
 */
@OptIn(ExperimentalAtomicApi::class)
class ByteBudgetReservation internal constructor(
    val bytes: Long,
    val trafficClass: OutboundTrafficClass,
    private val owner: NodeByteBudget,
) : AutoCloseable {
    private val released = AtomicBoolean(false)

    val isReleased: Boolean
        get() = released.load()

    /**
     * Releases the reserved bytes back to its owning [NodeByteBudget].
     *
     * @return `true` if this call freed the bytes; `false` if already released.
     */
    fun release(): Boolean {
        if (!released.compareAndSet(expectedValue = false, newValue = true)) {
            return false
        }
        owner.releaseInternal(bytes, trafficClass)
        return true
    }

    override fun close() {
        release()
    }
}

/**
 * Thread-safe per-node outbound byte-budget tracker.
 *
 * Limits total outstanding bytes to [maxTotalBytes] while reserving
 * [reservedControlBytes] exclusively for [OutboundTrafficClass.CONTROL_OR_ACK].
 */
@OptIn(ExperimentalAtomicApi::class)
class NodeByteBudget(
    val maxTotalBytes: Long = DEFAULT_MAX_TOTAL_BYTES,
    val reservedControlBytes: Long = DEFAULT_RESERVED_CONTROL_BYTES,
) {
    init {
        require(maxTotalBytes > 0L) {
            "maxTotalBytes must be positive, got $maxTotalBytes"
        }
        require(reservedControlBytes >= 0L) {
            "reservedControlBytes must be non-negative, got $reservedControlBytes"
        }
        require(reservedControlBytes <= maxTotalBytes) {
            "reservedControlBytes ($reservedControlBytes) must not exceed maxTotalBytes ($maxTotalBytes)"
        }
    }

    val maxDataBytes: Long = maxTotalBytes - reservedControlBytes

    private val state = AtomicReference(BudgetState(dataBytesUsed = 0L, controlBytesUsed = 0L))

    /**
     * Attempts to atomically reserve [bytes] for [trafficClass].
     *
     * @throws IllegalArgumentException if [bytes] is zero or negative.
     * @return a single-use [ByteBudgetReservation] if admitted, or `null` if over budget.
     */
    fun tryReserve(bytes: Long, trafficClass: OutboundTrafficClass): ByteBudgetReservation? {
        require(bytes > 0L) {
            "bytes must be positive, got $bytes"
        }

        while (true) {
            val current = state.load()
            val totalUsed = current.dataBytesUsed + current.controlBytesUsed
            val remainingTotal = maxTotalBytes - totalUsed
            if (bytes > remainingTotal) {
                return null
            }

            val updated = when (trafficClass) {
                OutboundTrafficClass.DATA -> {
                    val remainingData = maxDataBytes - current.dataBytesUsed
                    if (bytes > remainingData) {
                        return null
                    }
                    current.copy(dataBytesUsed = current.dataBytesUsed + bytes)
                }

                OutboundTrafficClass.CONTROL_OR_ACK -> {
                    current.copy(controlBytesUsed = current.controlBytesUsed + bytes)
                }
            }

            if (state.compareAndSet(current, updated)) {
                return ByteBudgetReservation(
                    bytes = bytes,
                    trafficClass = trafficClass,
                    owner = this,
                )
            }
        }
    }

    /** Returns an atomic snapshot of current byte usage. */
    fun snapshot(): NodeByteBudgetSnapshot {
        val current = state.load()
        return NodeByteBudgetSnapshot(
            dataBytesUsed = current.dataBytesUsed,
            controlBytesUsed = current.controlBytesUsed,
            maxTotalBytes = maxTotalBytes,
            reservedControlBytes = reservedControlBytes,
        )
    }

    internal fun releaseInternal(bytes: Long, trafficClass: OutboundTrafficClass) {
        while (true) {
            val current = state.load()
            val updated = when (trafficClass) {
                OutboundTrafficClass.DATA -> {
                    val nextData = current.dataBytesUsed - bytes
                    check(nextData >= 0L) {
                        "Data byte accounting underflow: ${current.dataBytesUsed} - $bytes"
                    }
                    current.copy(dataBytesUsed = nextData)
                }

                OutboundTrafficClass.CONTROL_OR_ACK -> {
                    val nextControl = current.controlBytesUsed - bytes
                    check(nextControl >= 0L) {
                        "Control/ACK byte accounting underflow: ${current.controlBytesUsed} - $bytes"
                    }
                    current.copy(controlBytesUsed = nextControl)
                }
            }

            if (state.compareAndSet(current, updated)) {
                return
            }
        }
    }

    private data class BudgetState(
        val dataBytesUsed: Long,
        val controlBytesUsed: Long,
    )

    companion object {
        /** F14 maximum live outbound bytes per node (1 MiB). */
        const val DEFAULT_MAX_TOTAL_BYTES: Long = 1_048_576L

        /** F14 outbound bytes reserved for control and ACK frames per node (64 KiB). */
        const val DEFAULT_RESERVED_CONTROL_BYTES: Long = 65_536L

        /** Creates a budget with the F14 defaults (1 MiB total, 64 KiB reserved for control/ACK). */
        fun withDefaultLimits(): NodeByteBudget = NodeByteBudget()
    }
}
