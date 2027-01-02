package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.AtomicLong
import kotlin.concurrent.atomics.AtomicReference
import kotlin.concurrent.atomics.ExperimentalAtomicApi

/**
 * Immutable aggregate summary of receipt latency measurements in milliseconds.
 *
 * Does not retain individual samples, message identifiers, or peer identifiers.
 * When [totalMillis] saturates at [Long.MAX_VALUE], [averageMillis] reflects that saturated total.
 */
data class ReceiptLatencyStats(
    val count: Long,
    val totalMillis: Long,
    val minMillis: Long?,
    val maxMillis: Long?,
) {
    /** Arithmetic mean in milliseconds, or `null` when no samples have been recorded. */
    val averageMillis: Double?
        get() = if (count == 0L) null else totalMillis.toDouble() / count.toDouble()
}

/**
 * Point-in-time aggregate diagnostics snapshot containing numeric measurements only.
 *
 * This model intentionally excludes message content, raw frames, cryptographic keys,
 * message identifiers, and persistent peer identifiers.
 *
 * Under concurrent updates, snapshots are **weakly consistent** across separate fields:
 * each counter and peak is read atomically, and [receiptLatency] is read as a single atomic unit,
 * but different fields may reflect slightly different instants.
 */
data class MeshDiagnosticsSnapshot(
    val relayDrops: Long,
    val retries: Long,
    val duplicateDrops: Long,
    val disconnects: Long,
    val frameErrors: Long,
    val clockRejections: Long,
    /** Monotonic high-water mark of queued (waiting) frames only. */
    val peakQueuedFrames: Int,
    /** Monotonic high-water mark of queued plus in-flight frames on a link. */
    val peakOutstandingFrames: Int,
    /** Monotonic high-water mark of queued plus in-flight outbound bytes per node. */
    val peakOutstandingBytes: Long,
    val receiptLatency: ReceiptLatencyStats,
)

/**
 * Thread-safe, standalone aggregate diagnostics collector for F14.
 *
 * All recording methods accept only no-arg events, non-negative numeric values, or
 * numeric-only capacity snapshots. No event history, content, raw frames, keys,
 * message IDs, or persistent peer identifiers are accepted or retained.
 */
@OptIn(ExperimentalAtomicApi::class)
class MeshDiagnostics {
    private val relayDrops = AtomicLong(0L)
    private val retries = AtomicLong(0L)
    private val duplicateDrops = AtomicLong(0L)
    private val disconnects = AtomicLong(0L)
    private val frameErrors = AtomicLong(0L)
    private val clockRejections = AtomicLong(0L)

    private val peakQueuedFrames = AtomicInt(0)
    private val peakOutstandingFrames = AtomicInt(0)
    private val peakOutstandingBytes = AtomicLong(0L)

    private val receiptLatency = AtomicReference(
        ReceiptLatencyStats(
            count = 0L,
            totalMillis = 0L,
            minMillis = null,
            maxMillis = null,
        ),
    )

    /** Records a relay frame dropped due to congestion or rate limiting. */
    fun recordRelayDrop() {
        incrementSaturating(relayDrops)
    }

    /** Records an outbound retry attempt. */
    fun recordRetry() {
        incrementSaturating(retries)
    }

    /** Records a duplicate frame drop. */
    fun recordDuplicateDrop() {
        incrementSaturating(duplicateDrops)
    }

    /** Records a link or peer disconnect. */
    fun recordDisconnect() {
        incrementSaturating(disconnects)
    }

    /** Records a malformed or invalid frame error. */
    fun recordFrameError() {
        incrementSaturating(frameErrors)
    }

    /** Records a frame rejected for clock-skew or timestamp validity rules. */
    fun recordClockRejection() {
        incrementSaturating(clockRejections)
    }

    /**
     * Updates [MeshDiagnosticsSnapshot.peakQueuedFrames] (queued frames only, excluding in-flight).
     *
     * @throws IllegalArgumentException if [count] is negative.
     */
    fun recordQueuedFrames(count: Int) {
        require(count >= 0) { "count must be non-negative, got $count" }
        updateMax(peakQueuedFrames, count)
    }

    /**
     * Updates [MeshDiagnosticsSnapshot.peakOutstandingFrames] (queued plus in-flight frames).
     *
     * @throws IllegalArgumentException if [count] is negative.
     */
    fun recordOutstandingFrames(count: Int) {
        require(count >= 0) { "count must be non-negative, got $count" }
        updateMax(peakOutstandingFrames, count)
    }

    /**
     * Updates [MeshDiagnosticsSnapshot.peakOutstandingFrames] from [snapshot]'s [LinkFrameCapacitySnapshot.totalUsed].
     *
     * @throws IllegalArgumentException if [LinkFrameCapacitySnapshot.totalUsed] is negative.
     */
    fun recordLinkCapacity(snapshot: LinkFrameCapacitySnapshot) {
        recordOutstandingFrames(snapshot.totalUsed)
    }

    /**
     * Updates [MeshDiagnosticsSnapshot.peakOutstandingBytes] (queued plus in-flight outbound bytes).
     *
     * @throws IllegalArgumentException if [bytes] is negative.
     */
    fun recordOutstandingBytes(bytes: Long) {
        require(bytes >= 0L) { "bytes must be non-negative, got $bytes" }
        updateMax(peakOutstandingBytes, bytes)
    }

    /**
     * Updates [MeshDiagnosticsSnapshot.peakOutstandingBytes] from [snapshot]'s [NodeByteBudgetSnapshot.totalBytesUsed].
     *
     * @throws IllegalArgumentException if [NodeByteBudgetSnapshot.totalBytesUsed] is negative.
     */
    fun recordNodeBudget(snapshot: NodeByteBudgetSnapshot) {
        recordOutstandingBytes(snapshot.totalBytesUsed)
    }

    /**
     * Records a single receipt latency observation in milliseconds.
     *
     * Updates count, saturating total, min, and max atomically without retaining the sample.
     *
     * @throws IllegalArgumentException if [latencyMillis] is negative.
     */
    fun recordReceiptLatencyMillis(latencyMillis: Long) {
        require(latencyMillis >= 0L) { "latencyMillis must be non-negative, got $latencyMillis" }
        while (true) {
            val current = receiptLatency.load()
            val nextCount = if (current.count == Long.MAX_VALUE) Long.MAX_VALUE else current.count + 1L
            val nextTotal = if (latencyMillis > Long.MAX_VALUE - current.totalMillis) {
                Long.MAX_VALUE
            } else {
                current.totalMillis + latencyMillis
            }
            val nextMin = if (current.minMillis == null || latencyMillis < current.minMillis) {
                latencyMillis
            } else {
                current.minMillis
            }
            val nextMax = if (current.maxMillis == null || latencyMillis > current.maxMillis) {
                latencyMillis
            } else {
                current.maxMillis
            }
            val updated = ReceiptLatencyStats(
                count = nextCount,
                totalMillis = nextTotal,
                minMillis = nextMin,
                maxMillis = nextMax,
            )
            if (receiptLatency.compareAndSet(current, updated)) {
                return
            }
        }
    }

    /**
     * Returns a **weakly consistent** snapshot of all current aggregate diagnostics.
     *
     * Individual counters, peaks, and the [ReceiptLatencyStats] group are each atomic,
     * but concurrent updates may cause different fields in one snapshot to reflect
     * slightly different instants.
     */
    fun snapshot(): MeshDiagnosticsSnapshot = MeshDiagnosticsSnapshot(
        relayDrops = relayDrops.load(),
        retries = retries.load(),
        duplicateDrops = duplicateDrops.load(),
        disconnects = disconnects.load(),
        frameErrors = frameErrors.load(),
        clockRejections = clockRejections.load(),
        peakQueuedFrames = peakQueuedFrames.load(),
        peakOutstandingFrames = peakOutstandingFrames.load(),
        peakOutstandingBytes = peakOutstandingBytes.load(),
        receiptLatency = receiptLatency.load(),
    )

    private fun incrementSaturating(counter: AtomicLong) {
        while (true) {
            val current = counter.load()
            if (current == Long.MAX_VALUE || counter.compareAndSet(current, current + 1L)) {
                return
            }
        }
    }

    private fun updateMax(gauge: AtomicInt, value: Int) {
        while (true) {
            val current = gauge.load()
            if (value <= current || gauge.compareAndSet(current, value)) {
                return
            }
        }
    }

    private fun updateMax(gauge: AtomicLong, value: Long) {
        while (true) {
            val current = gauge.load()
            if (value <= current || gauge.compareAndSet(current, value)) {
                return
            }
        }
    }
}
