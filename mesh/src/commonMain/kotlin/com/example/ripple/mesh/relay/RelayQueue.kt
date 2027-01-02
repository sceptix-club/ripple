package com.example.ripple.mesh.relay

/**
 * Bounded in-memory temporary store-and-forward queue for F11.
 *
 * Rules:
 * - Holds forwardable DATA and pending ACKs when no eligible link exists.
 * - Maximum 64 frames / 256 KiB total, reserving 8 frames / 32 KiB for ACKs
 *   (DATA capped at 56 frames / 224 KiB; ACKs may also use otherwise-unused capacity).
 * - Strict FIFO ordering (no ACK-priority scheduling).
 * - Holding window is `min(maxHoldMillis, remainingPacketLifetimeMillis)`, pinned to
 *   monotonic time at enqueue.
 * - Rejects expired packets and non-local packets with zero remaining hops.
 * - Purges expired entries before capacity checks; counts rejected/dropped traffic
 *   without exposing payloads or peer identifiers.
 * - Reruns forwarding via [RelayForwarder] on [onNeighbourJoined] / [onCapacityReturned]
 *   without re-ingesting retained copies as new duplicates, preserving hop budget and
 *   opaque forwarding handles.
 * - Removes entries on successful handoff, expiry, terminal forwarding outcome, or
 *   [onSessionStop].
 *
 * Not thread-safe; callers serialize access on the mesh event loop / single actor.
 */
class RelayQueue(
    private val clock: RelayClock,
    private val forwarder: RelayForwarder,
    private val pinListener: RelayPinListener = RelayPinListener.NO_OP,
    private val policy: RelayQueuePolicy = RelayQueuePolicy(),
) {
    private class StoredEntry(
        val sequence: Long,
        val forwardingHandle: Any,
        val kind: RelayPacketKind,
        val frameBytes: ByteArray,
        val hopsLeft: Int,
        val expiresAtEpochSeconds: Long,
        val expiresAtMonotonicMillis: Long,
        val isLocalOrigin: Boolean,
    ) {
        val frameSize: Int
            get() = frameBytes.size

        fun toPublicEntry(): RelayEntry = RelayEntry(
            sequence = sequence,
            forwardingHandle = forwardingHandle,
            kind = kind,
            frameBytes = frameBytes,
            hopsLeft = hopsLeft,
            expiresAtEpochSeconds = expiresAtEpochSeconds,
            expiresAtMonotonicMillis = expiresAtMonotonicMillis,
            isLocalOrigin = isLocalOrigin,
        )
    }

    private val entries = LinkedHashMap<Long, StoredEntry>()
    private var nextSequence: Long = 0L

    private var currentDataFrames: Int = 0
    private var currentDataBytes: Long = 0L
    private var currentAckFrames: Int = 0
    private var currentAckBytes: Long = 0L

    private var enqueuedData: Long = 0L
    private var enqueuedAck: Long = 0L
    private var handedOffCount: Long = 0L
    private var expiredRemovedCount: Long = 0L
    private var terminalRemovedCount: Long = 0L
    private var sessionClearedCount: Long = 0L
    private var rejectedInvalid: Long = 0L
    private var rejectedInvalidHops: Long = 0L
    private var rejectedHopLimit: Long = 0L
    private var rejectedExpired: Long = 0L
    private var rejectedOversized: Long = 0L
    private var rejectedDataCapacity: Long = 0L
    private var rejectedTotalCapacity: Long = 0L
    private var rejectedDuplicateHandle: Long = 0L

    private val totalFrames: Int
        get() = currentDataFrames + currentAckFrames

    private val totalBytes: Long
        get() = currentDataBytes + currentAckBytes

    /** Attempts to retain [request] in FIFO order under capacity, hop, and lifetime bounds. */
    fun enqueue(request: RelayHoldRequest): RelayEnqueueResult {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()

        val size = request.frameSize
        if (size <= 0) {
            rejectedInvalid++
            return RelayEnqueueResult.Rejected(RelayDropReason.INVALID_FRAME)
        }
        if (request.hopsLeft < 0 || request.hopsLeft > policy.maxHops) {
            rejectedInvalidHops++
            return RelayEnqueueResult.Rejected(RelayDropReason.INVALID_HOPS)
        }
        if (request.hopsLeft == 0 && !request.isLocalOrigin) {
            rejectedHopLimit++
            return RelayEnqueueResult.Rejected(RelayDropReason.HOP_LIMIT)
        }

        val maxSingleFrameBytes = if (request.kind == RelayPacketKind.DATA) {
            policy.maxDataBytes
        } else {
            policy.maxBytes
        }
        if (size.toLong() > maxSingleFrameBytes) {
            rejectedOversized++
            return RelayEnqueueResult.Rejected(RelayDropReason.OVERSIZED_FRAME)
        }

        val remainingPacketMillis = remainingPacketLifetimeMillis(
            expiresAtEpochSeconds = request.expiresAtEpochSeconds,
            nowEpochMillis = nowEpoch,
        )
        if (remainingPacketMillis <= 0L) {
            rejectedExpired++
            return RelayEnqueueResult.Rejected(RelayDropReason.EXPIRED)
        }

        purgeExpiredAt(nowMonotonic)

        if (entries.values.any { it.forwardingHandle === request.forwardingHandle }) {
            rejectedDuplicateHandle++
            return RelayEnqueueResult.Rejected(RelayDropReason.DUPLICATE_HANDLE)
        }

        checkCapacity(request.kind, size)?.let { reason ->
            return RelayEnqueueResult.Rejected(reason)
        }

        val holdMillis = minOf(policy.maxHoldMillis, remainingPacketMillis)
        val stored = StoredEntry(
            sequence = nextSequence++,
            forwardingHandle = request.forwardingHandle,
            kind = request.kind,
            frameBytes = request.frameBytes(),
            hopsLeft = request.hopsLeft,
            expiresAtEpochSeconds = request.expiresAtEpochSeconds,
            expiresAtMonotonicMillis = safeAddMillis(nowMonotonic, holdMillis),
            isLocalOrigin = request.isLocalOrigin,
        )
        entries[stored.sequence] = stored
        if (stored.kind == RelayPacketKind.DATA) {
            currentDataFrames++
            currentDataBytes += stored.frameSize.toLong()
            enqueuedData++
        } else {
            currentAckFrames++
            currentAckBytes += stored.frameSize.toLong()
            enqueuedAck++
        }
        pinListener.onPinned(stored.forwardingHandle)
        return RelayEnqueueResult.Enqueued(stored.toPublicEntry())
    }

    /** Triggered when a neighbour joins; reruns forwarding in FIFO order. */
    fun onNeighbourJoined(): RelayDrainReport = drainEligible()

    /** Triggered when outbound link capacity returns; reruns forwarding in FIFO order. */
    fun onCapacityReturned(): RelayDrainReport = drainEligible()

    /**
     * Purges expired entries, then retries retained copies in strict FIFO order.
     *
     * Entries returning [RelayForwardOutcome.STILL_BLOCKED] keep their FIFO position.
     * Entries returning [RelayForwardOutcome.HANDED_OFF], [RelayForwardOutcome.EXPIRED],
     * [RelayForwardOutcome.HOP_LIMIT], or [RelayForwardOutcome.INACTIVE] are removed and unpinned.
     */
    fun drainEligible(): RelayDrainReport {
        val expiredBeforeDrain = purgeExpiredAt(clock.monotonicMillis())
        var attempted = 0
        var handedOff = 0
        var stillBlocked = 0
        var expiredRemoved = expiredBeforeDrain
        var terminalRemoved = 0

        val snapshotKeys = entries.keys.toList()
        for (sequence in snapshotKeys) {
            val stored = entries[sequence] ?: continue
            val nowMonotonic = clock.monotonicMillis()
            if (nowMonotonic >= stored.expiresAtMonotonicMillis) {
                removeEntry(sequence)
                expiredRemovedCount++
                expiredRemoved++
                pinListener.onUnpinned(stored.forwardingHandle)
                continue
            }

            attempted++
            when (forwarder.retry(stored.toPublicEntry())) {
                RelayForwardOutcome.HANDED_OFF -> {
                    removeEntry(sequence)
                    handedOffCount++
                    handedOff++
                    pinListener.onUnpinned(stored.forwardingHandle)
                }
                RelayForwardOutcome.STILL_BLOCKED -> {
                    stillBlocked++
                }
                RelayForwardOutcome.EXPIRED -> {
                    removeEntry(sequence)
                    expiredRemovedCount++
                    expiredRemoved++
                    pinListener.onUnpinned(stored.forwardingHandle)
                }
                RelayForwardOutcome.HOP_LIMIT,
                RelayForwardOutcome.INACTIVE,
                -> {
                    removeEntry(sequence)
                    terminalRemovedCount++
                    terminalRemoved++
                    pinListener.onUnpinned(stored.forwardingHandle)
                }
            }
        }

        return RelayDrainReport(
            attempted = attempted,
            handedOff = handedOff,
            stillBlocked = stillBlocked,
            expiredRemoved = expiredRemoved,
            terminalRemoved = terminalRemoved,
        )
    }

    /** Purges all entries whose holding window has expired. Returns the number removed. */
    fun purgeExpired(): Int = purgeExpiredAt(clock.monotonicMillis())

    /** Removes and unpins all retained entries on session stop. Returns the number cleared. */
    fun onSessionStop(): Int {
        val handles = entries.values.map { it.forwardingHandle }
        val cleared = handles.size
        entries.clear()
        currentDataFrames = 0
        currentDataBytes = 0L
        currentAckFrames = 0
        currentAckBytes = 0L
        sessionClearedCount += cleared.toLong()
        for (handle in handles) {
            pinListener.onUnpinned(handle)
        }
        return cleared
    }

    /** Returns a redacted snapshot of current occupancy and aggregate counters. */
    fun counters(): RelayCounters {
        purgeExpiredAt(clock.monotonicMillis())
        return RelayCounters(
            currentTotalFrames = totalFrames,
            currentTotalBytes = totalBytes,
            currentDataFrames = currentDataFrames,
            currentDataBytes = currentDataBytes,
            currentAckFrames = currentAckFrames,
            currentAckBytes = currentAckBytes,
            enqueuedData = enqueuedData,
            enqueuedAck = enqueuedAck,
            handedOffCount = handedOffCount,
            expiredRemovedCount = expiredRemovedCount,
            terminalRemovedCount = terminalRemovedCount,
            sessionClearedCount = sessionClearedCount,
            rejectedInvalid = rejectedInvalid,
            rejectedInvalidHops = rejectedInvalidHops,
            rejectedHopLimit = rejectedHopLimit,
            rejectedExpired = rejectedExpired,
            rejectedOversized = rejectedOversized,
            rejectedDataCapacity = rejectedDataCapacity,
            rejectedTotalCapacity = rejectedTotalCapacity,
            rejectedDuplicateHandle = rejectedDuplicateHandle,
        )
    }

    private fun checkCapacity(kind: RelayPacketKind, size: Int): RelayDropReason? {
        val required = size.toLong()
        if (kind == RelayPacketKind.DATA) {
            if (currentDataFrames >= policy.maxDataFrames) {
                rejectedDataCapacity++
                return RelayDropReason.DATA_SLOT_LIMIT
            }
            if (currentDataBytes > policy.maxDataBytes - required) {
                rejectedDataCapacity++
                return RelayDropReason.DATA_BYTE_LIMIT
            }
        }
        if (totalFrames >= policy.maxFrames) {
            rejectedTotalCapacity++
            return RelayDropReason.CAPACITY_TOTAL_FRAMES
        }
        if (totalBytes > policy.maxBytes - required) {
            rejectedTotalCapacity++
            return RelayDropReason.CAPACITY_TOTAL_BYTES
        }
        return null
    }

    private fun purgeExpiredAt(nowMonotonic: Long): Int {
        val expired = ArrayList<StoredEntry>()
        val iterator = entries.entries.iterator()
        while (iterator.hasNext()) {
            val entry = iterator.next().value
            if (nowMonotonic >= entry.expiresAtMonotonicMillis) {
                iterator.remove()
                decrementAccounting(entry)
                expired.add(entry)
            }
        }
        if (expired.isNotEmpty()) {
            expiredRemovedCount += expired.size.toLong()
            for (entry in expired) {
                pinListener.onUnpinned(entry.forwardingHandle)
            }
        }
        return expired.size
    }

    private fun removeEntry(sequence: Long) {
        val removed = entries.remove(sequence) ?: return
        decrementAccounting(removed)
    }

    private fun decrementAccounting(entry: StoredEntry) {
        if (entry.kind == RelayPacketKind.DATA) {
            currentDataFrames--
            currentDataBytes -= entry.frameSize.toLong()
        } else {
            currentAckFrames--
            currentAckBytes -= entry.frameSize.toLong()
        }
    }

    private fun remainingPacketLifetimeMillis(expiresAtEpochSeconds: Long, nowEpochMillis: Long): Long {
        val expiresAtEpochMillis = when {
            expiresAtEpochSeconds > MAX_EPOCH_SECONDS -> Long.MAX_VALUE
            expiresAtEpochSeconds < MIN_EPOCH_SECONDS -> Long.MIN_VALUE
            else -> expiresAtEpochSeconds * MILLIS_PER_SECOND
        }
        if (expiresAtEpochMillis == Long.MAX_VALUE && nowEpochMillis < 0L) {
            return Long.MAX_VALUE
        }
        if (expiresAtEpochMillis <= nowEpochMillis) {
            return 0L
        }
        val remaining = expiresAtEpochMillis - nowEpochMillis
        return if (remaining < 0L) Long.MAX_VALUE else remaining
    }

    private fun safeAddMillis(base: Long, delta: Long): Long {
        if (delta <= 0L) return base
        return if (base > Long.MAX_VALUE - delta) Long.MAX_VALUE else base + delta
    }

    private companion object {
        const val MILLIS_PER_SECOND: Long = 1_000L
        const val MAX_EPOCH_SECONDS: Long = Long.MAX_VALUE / MILLIS_PER_SECOND
        const val MIN_EPOCH_SECONDS: Long = Long.MIN_VALUE / MILLIS_PER_SECOND
    }
}
