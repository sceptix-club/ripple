package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicBoolean
import kotlin.concurrent.atomics.ExperimentalAtomicApi

/**
 * Reason an outbound frame was not admitted to an [OutboundLinkScheduler].
 */
enum class EnqueueFailure {
    LINK_FULL,
    NODE_BUDGET_FULL,
}

/**
 * Result of attempting to enqueue an outbound frame on an [OutboundLinkScheduler].
 */
sealed interface EnqueueResult {
    data object Admitted : EnqueueResult
    data class Rejected(val reason: EnqueueFailure) : EnqueueResult
}

/**
 * Dequeued frame that retains ownership of both its per-link slot and node byte reservations.
 *
 * The single writer must call [release] (or [close]) once the frame reaches a terminal outcome
 * (send success, permanent failure, or cancellation). Subsequent or concurrent calls are no-ops.
 */
@OptIn(ExperimentalAtomicApi::class)
class ScheduledFrame<S : Any, T> internal constructor(
    val source: S,
    val payload: T,
    val byteSize: Long,
    val trafficClass: OutboundTrafficClass,
    private val slotReservation: FrameSlotReservation,
    private val byteReservation: ByteBudgetReservation,
) : AutoCloseable {
    private val released = AtomicBoolean(false)

    val isReleased: Boolean
        get() = released.load()

    /**
     * Releases both the per-link frame slot and per-node byte reservations.
     *
     * @return `true` if this call performed the release; `false` if already released.
     */
    fun release(): Boolean {
        if (!released.compareAndSet(expectedValue = false, newValue = true)) {
            return false
        }
        val slotReleased = slotReservation.release()
        val bytesReleased = byteReservation.release()
        return slotReleased || bytesReleased
    }

    override fun close() {
        release()
    }
}

/**
 * Thread-safe bounded per-link outbound scheduler with per-source FIFO queues
 * and a single round-robin rotation ring across non-empty sources.
 *
 * Both [OutboundTrafficClass.CONTROL_OR_ACK] and [OutboundTrafficClass.DATA] share the
 * same round-robin dequeue ring; reserved capacity is enforced by [linkCapacity] and [nodeBudget].
 */
class OutboundLinkScheduler<S : Any, T>(
    private val linkCapacity: LinkFrameCapacity = LinkFrameCapacity.withDefaultLimits(),
    private val nodeBudget: NodeByteBudget = NodeByteBudget.withDefaultLimits(),
) {
    private val lock = MonitorLock()
    private val sourceQueues = HashMap<S, ArrayDeque<ScheduledFrame<S, T>>>()
    private val activeSources = ArrayDeque<S>()
    private var queuedCountInternal: Int = 0

    /**
     * Attempts to admit [payload] from [source] onto this link.
     *
     * Validates [byteSize] before acquiring capacity. Acquires the per-link frame slot first,
     * then the shared node byte reservation; releases the slot immediately if byte reservation fails.
     *
     * @throws IllegalArgumentException if [byteSize] is zero or negative.
     */
    fun enqueue(
        source: S,
        payload: T,
        byteSize: Long,
        trafficClass: OutboundTrafficClass,
    ): EnqueueResult {
        require(byteSize > 0L) {
            "byteSize must be positive, got $byteSize"
        }

        val slotReservation = linkCapacity.tryAcquire(trafficClass)
            ?: return EnqueueResult.Rejected(EnqueueFailure.LINK_FULL)

        val byteReservation = try {
            nodeBudget.tryReserve(byteSize, trafficClass)
        } catch (t: Throwable) {
            cleanupSafely(t) { slotReservation.release() }
            throw t
        } ?: run {
            val _ = slotReservation.release()
            return EnqueueResult.Rejected(EnqueueFailure.NODE_BUDGET_FULL)
        }

        val _ = enqueueWithReservations(
            source = source,
            payload = payload,
            byteSize = byteSize,
            trafficClass = trafficClass,
            slotReservation = slotReservation,
            byteReservation = byteReservation,
            admit = { true },
        )

        return EnqueueResult.Admitted
    }

    /**
     * Enqueues a frame whose per-link slot and node byte reservations have already been acquired,
     * invoking [admit] only after queue lookup, allocation, and map/ring insertion succeed.
     *
     * Used by [OutboundTrafficController] so rate-limit tokens are never consumed when capacity
     * admission or queue insertion throws. If [admit] returns `false`, queue/ring state is rolled
     * back cleanly and this method returns `false` so the caller can release reservations.
     * If any step throws, both reservations are released once and the original exception is rethrown.
     */
    internal fun enqueuePreReserved(
        source: S,
        payload: T,
        byteSize: Long,
        trafficClass: OutboundTrafficClass,
        slotReservation: FrameSlotReservation,
        byteReservation: ByteBudgetReservation,
        admit: () -> Boolean,
    ): Boolean = enqueueWithReservations(
        source = source,
        payload = payload,
        byteSize = byteSize,
        trafficClass = trafficClass,
        slotReservation = slotReservation,
        byteReservation = byteReservation,
        admit = admit,
    )

    private fun enqueueWithReservations(
        source: S,
        payload: T,
        byteSize: Long,
        trafficClass: OutboundTrafficClass,
        slotReservation: FrameSlotReservation,
        byteReservation: ByteBudgetReservation,
        admit: () -> Boolean,
    ): Boolean {
        try {
            val scheduled = ScheduledFrame(
                source = source,
                payload = payload,
                byteSize = byteSize,
                trafficClass = trafficClass,
                slotReservation = slotReservation,
                byteReservation = byteReservation,
            )

            val admitted = lock.withLock {
                val existingQueue = sourceQueues[source]
                if (existingQueue == null) {
                    val newQueue = ArrayDeque<ScheduledFrame<S, T>>().apply {
                        addLast(scheduled)
                    }
                    activeSources.addLast(source)
                    try {
                        sourceQueues[source] = newQueue
                    } catch (t: Throwable) {
                        activeSources.removeLast()
                        throw t
                    }
                    val ok = try {
                        admit()
                    } catch (t: Throwable) {
                        newQueue.removeLast()
                        activeSources.removeLast()
                        cleanupSafely(t) { sourceQueues.remove(source) }
                        throw t
                    }
                    if (!ok) {
                        newQueue.removeLast()
                        activeSources.removeLast()
                        val _ = sourceQueues.remove(source)
                        return@withLock false
                    }
                } else {
                    existingQueue.addLast(scheduled)
                    val ok = try {
                        admit()
                    } catch (t: Throwable) {
                        existingQueue.removeLast()
                        throw t
                    }
                    if (!ok) {
                        existingQueue.removeLast()
                        return@withLock false
                    }
                }
                queuedCountInternal++
                true
            }

            if (!admitted) {
                byteReservation.release()
                slotReservation.release()
            }
            return admitted
        } catch (t: Throwable) {
            // Release each single-use handle independently so cleanup cannot mask the original
            // failure or leave either resource leaked if ScheduledFrame, insertion, or admit throws.
            cleanupSafely(t) { byteReservation.release() }
            cleanupSafely(t) { slotReservation.release() }
            throw t
        }
    }

    private inline fun cleanupSafely(primary: Throwable, cleanupAction: () -> Any?) {
        try {
            val _ = cleanupAction()
        } catch (cleanupError: Throwable) {
            primary.addSuppressed(cleanupError)
        }
    }

    /**
     * Dequeues the next frame in round-robin source order for the link's single writer.
     *
     * Capacity remains reserved until the caller invokes [ScheduledFrame.release] or [ScheduledFrame.close].
     */
    fun pollNext(): ScheduledFrame<S, T>? = lock.withLock {
        while (activeSources.isNotEmpty()) {
            val source = activeSources.removeFirst()
            val queue = sourceQueues[source] ?: continue
            val next = queue.removeFirstOrNull()
            if (queue.isEmpty()) {
                sourceQueues.remove(source)
            } else {
                activeSources.addLast(source)
            }
            if (next != null) {
                queuedCountInternal--
                return@withLock next
            }
        }
        null
    }

    /**
     * Clears all currently queued frames and releases their reservations.
     *
     * Frames already handed to the writer via [pollNext] are not affected.
     *
     * @return the number of queued frames cleared and released.
     */
    fun clear(): Int {
        val cleared = lock.withLock {
            if (queuedCountInternal == 0) {
                return@withLock emptyList()
            }
            val frames = ArrayList<ScheduledFrame<S, T>>(queuedCountInternal)
            for (queue in sourceQueues.values) {
                frames.addAll(queue)
            }
            sourceQueues.clear()
            activeSources.clear()
            queuedCountInternal = 0
            frames
        }

        cleared.forEach { it.release() }
        return cleared.size
    }

    /** Returns the number of frames currently waiting in the scheduler queues. */
    fun queuedCount(): Int = lock.withLock { queuedCountInternal }
}
