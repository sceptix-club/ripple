package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi

/**
 * Minimal traffic class distinguishing ordinary data from reserved control/ACK traffic.
 *
 * Callers classify frames before admission; this module does not define wire-protocol kinds.
 */
enum class OutboundTrafficClass {
    /** Ordinary data traffic; may not consume capacity reserved for control/ACK frames. */
    DATA,

    /** Control and ACK traffic; may use reserved capacity and any otherwise available capacity. */
    CONTROL_OR_ACK,
}

/**
 * Immutable atomic snapshot of a [LinkFrameCapacity]'s current usage.
 */
data class LinkFrameCapacitySnapshot(
    val dataUsed: Int,
    val controlUsed: Int,
    val maxTotalFrames: Int,
    val reservedControlFrames: Int,
) {
    val maxDataFrames: Int
        get() = maxTotalFrames - reservedControlFrames

    val totalUsed: Int
        get() = dataUsed + controlUsed

    val remainingTotal: Int
        get() = maxTotalFrames - totalUsed

    val remainingData: Int
        get() = minOf(maxDataFrames - dataUsed, remainingTotal)
}

/**
 * Single-use ownership handle for an admitted outbound link frame slot.
 *
 * Call [release] (or [close]) once the frame reaches a terminal outcome.
 * Subsequent or concurrent release calls are safe no-ops returning `false`.
 */
@OptIn(ExperimentalAtomicApi::class)
class FrameSlotReservation internal constructor(
    val trafficClass: OutboundTrafficClass,
    private val owner: LinkFrameCapacity,
) : AutoCloseable {
    private val released = AtomicBoolean(false)

    val isReleased: Boolean
        get() = released.load()

    /**
     * Releases the reserved frame slot back to its owning [LinkFrameCapacity].
     *
     * @return `true` if this call freed the slot; `false` if it had already been released.
     */
    fun release(): Boolean {
        if (!released.compareAndSet(expectedValue = false, newValue = true)) {
            return false
        }
        owner.releaseInternal(trafficClass)
        return true
    }

    override fun close() {
        release()
    }
}

/**
 * Thread-safe per-link outbound frame-slot capacity tracker.
 *
 * Limits total outstanding frames to [maxTotalFrames] while reserving
 * [reservedControlFrames] exclusively for [OutboundTrafficClass.CONTROL_OR_ACK].
 */
@OptIn(ExperimentalAtomicApi::class)
class LinkFrameCapacity(
    val maxTotalFrames: Int = DEFAULT_MAX_TOTAL_FRAMES,
    val reservedControlFrames: Int = DEFAULT_RESERVED_CONTROL_FRAMES,
) {
    init {
        require(maxTotalFrames > 0) {
            "maxTotalFrames must be positive, got $maxTotalFrames"
        }
        require(reservedControlFrames >= 0) {
            "reservedControlFrames must be non-negative, got $reservedControlFrames"
        }
        require(reservedControlFrames <= maxTotalFrames) {
            "reservedControlFrames ($reservedControlFrames) must not exceed maxTotalFrames ($maxTotalFrames)"
        }
    }

    val maxDataFrames: Int = maxTotalFrames - reservedControlFrames

    private val state = AtomicReference(CapacityState(dataUsed = 0, controlUsed = 0))

    /**
     * Attempts to atomically admit one frame slot for [trafficClass].
     *
     * @return a single-use [FrameSlotReservation] if admitted, or `null` if capacity is exhausted.
     */
    fun tryAcquire(trafficClass: OutboundTrafficClass): FrameSlotReservation? {
        while (true) {
            val current = state.load()
            val totalUsed = current.dataUsed + current.controlUsed
            if (totalUsed >= maxTotalFrames) {
                return null
            }

            val updated = when (trafficClass) {
                OutboundTrafficClass.DATA -> {
                    if (current.dataUsed >= maxDataFrames) {
                        return null
                    }
                    current.copy(dataUsed = current.dataUsed + 1)
                }

                OutboundTrafficClass.CONTROL_OR_ACK -> {
                    current.copy(controlUsed = current.controlUsed + 1)
                }
            }

            if (state.compareAndSet(current, updated)) {
                return FrameSlotReservation(trafficClass = trafficClass, owner = this)
            }
        }
    }

    /** Returns an atomic snapshot of current slot usage. */
    fun snapshot(): LinkFrameCapacitySnapshot {
        val current = state.load()
        return LinkFrameCapacitySnapshot(
            dataUsed = current.dataUsed,
            controlUsed = current.controlUsed,
            maxTotalFrames = maxTotalFrames,
            reservedControlFrames = reservedControlFrames,
        )
    }

    internal fun releaseInternal(trafficClass: OutboundTrafficClass) {
        while (true) {
            val current = state.load()
            val updated = when (trafficClass) {
                OutboundTrafficClass.DATA -> {
                    val nextData = current.dataUsed - 1
                    check(nextData >= 0) {
                        "Data frame slot accounting underflow: ${current.dataUsed} - 1"
                    }
                    current.copy(dataUsed = nextData)
                }

                OutboundTrafficClass.CONTROL_OR_ACK -> {
                    val nextControl = current.controlUsed - 1
                    check(nextControl >= 0) {
                        "Control/ACK frame slot accounting underflow: ${current.controlUsed} - 1"
                    }
                    current.copy(controlUsed = nextControl)
                }
            }

            if (state.compareAndSet(current, updated)) {
                return
            }
        }
    }

    private data class CapacityState(
        val dataUsed: Int,
        val controlUsed: Int,
    )

    companion object {
        /** F14 maximum outstanding outbound frames per link. */
        const val DEFAULT_MAX_TOTAL_FRAMES: Int = 32

        /** F14 slots reserved for control and ACK frames per link. */
        const val DEFAULT_RESERVED_CONTROL_FRAMES: Int = 4

        /** Creates a capacity tracker with the F14 defaults (32 total, 4 reserved for control/ACK). */
        fun withDefaultLimits(): LinkFrameCapacity = LinkFrameCapacity()
    }
}
