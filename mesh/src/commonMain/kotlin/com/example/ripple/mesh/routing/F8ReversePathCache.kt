package com.example.ripple.mesh.routing

/**
 * Result of querying [F8ReversePathCache].
 */
sealed interface F8CacheLookup<out T> {
    data class Hit<T>(val value: T) : F8CacheLookup<T>
    data object Expired : F8CacheLookup<Nothing>
    data object Missing : F8CacheLookup<Nothing>
}

/**
 * Bounded reverse-path cache mapping DATA `(sourceId, destinationId, messageId)`
 * to the first-seen incoming neighbour until expiry.
 *
 * Rules:
 * - Preserves the original ingress neighbour and expiry for duplicate DATA.
 * - Retains entries until the original packet expires, pinned to monotonic time at receipt.
 * - Enforces [F8Policy.maxCacheEntries] (default 512), purging expired entries before evicting oldest.
 * - Invalidates all entries pointing to a disconnected neighbour.
 *
 * Not thread-safe; callers serialize access on the router's single event loop / mutex.
 */
class F8ReversePathCache(
    private val clock: F8Clock,
    private val policy: F8Policy = F8Policy(),
) {
    private data class Entry(
        val incomingNeighbour: F8NeighbourId,
        val expiresAtMonotonicMillis: Long,
    )

    private val entries = LinkedHashMap<F8ReversePathKey, Entry>()

    /** Current number of stored entries (expired entries purged on [purgeExpired], reads, and writes). */
    val size: Int
        get() = entries.size

    /**
     * Records the incoming neighbour on first receipt of DATA.
     *
     * Returns `true` when inserted; returns `false` when an unexpired entry already
     * exists (original preserved) or when the packet is already expired.
     */
    fun recordFirstReceipt(
        key: F8ReversePathKey,
        incomingNeighbour: F8NeighbourId,
        expiresAtEpochSeconds: Long,
    ): Boolean = recordFirstReceiptAt(
        key = key,
        incomingNeighbour = incomingNeighbour,
        expiresAtEpochSeconds = expiresAtEpochSeconds,
        nowMonotonicMillis = clock.monotonicMillis(),
        nowEpochMillis = clock.epochMillis(),
    ) == F8ReversePathRecordResult.RECORDED

    /**
     * Records using a single caller-provided clock snapshot so expiry checks and
     * storage decisions cannot observe conflicting timestamps.
     */
    internal fun recordFirstReceiptAt(
        key: F8ReversePathKey,
        incomingNeighbour: F8NeighbourId,
        expiresAtEpochSeconds: Long,
        nowMonotonicMillis: Long,
        nowEpochMillis: Long,
    ): F8ReversePathRecordResult {
        purgeExpiredAt(nowMonotonicMillis)

        val remainingPacketMillis = F8TimeMath.remainingPacketLifetimeMillis(
            expiresAtEpochSeconds = expiresAtEpochSeconds,
            nowEpochMillis = nowEpochMillis,
        )
        if (remainingPacketMillis <= 0L) {
            return F8ReversePathRecordResult.REJECTED_EXPIRED
        }

        if (entries.containsKey(key)) {
            return F8ReversePathRecordResult.DUPLICATE_PRESERVED
        }

        evictOldestIfFull()
        val expiresAtMonotonic = F8TimeMath.safeAddMillis(nowMonotonicMillis, remainingPacketMillis)
        entries[key] = Entry(
            incomingNeighbour = incomingNeighbour,
            expiresAtMonotonicMillis = expiresAtMonotonic,
        )
        return F8ReversePathRecordResult.RECORDED
    }

    /** Looks up the reverse-path neighbour for [key], distinguishing missing vs newly expired. */
    fun lookup(key: F8ReversePathKey): F8CacheLookup<F8NeighbourId> {
        val nowMonotonic = clock.monotonicMillis()
        val entry = entries[key]
        val result = when {
            entry == null -> F8CacheLookup.Missing
            nowMonotonic >= entry.expiresAtMonotonicMillis -> {
                entries.remove(key)
                F8CacheLookup.Expired
            }
            else -> F8CacheLookup.Hit(entry.incomingNeighbour)
        }
        purgeExpiredAt(nowMonotonic)
        return result
    }

    /** Looks up the reverse-path neighbour matching an ACK packet's reversed endpoints. */
    fun lookupForAck(
        ackSourceId: F8NodeId,
        ackDestinationId: F8NodeId,
        messageId: F8MessageId,
    ): F8CacheLookup<F8NeighbourId> = lookup(
        F8ReversePathKey.fromAck(
            ackSourceId = ackSourceId,
            ackDestinationId = ackDestinationId,
            messageId = messageId,
        )
    )

    /** Removes all entries whose remembered incoming neighbour equals [neighbourId]. */
    fun invalidateNeighbour(neighbourId: F8NeighbourId): Int {
        purgeExpiredAt(clock.monotonicMillis())
        var removed = 0
        val iterator = entries.entries.iterator()
        while (iterator.hasNext()) {
            if (iterator.next().value.incomingNeighbour == neighbourId) {
                iterator.remove()
                removed++
            }
        }
        return removed
    }

    /** Removes all entries expired at the current monotonic time. */
    fun purgeExpired(): Int = purgeExpiredAt(clock.monotonicMillis())

    private fun purgeExpiredAt(nowMonotonic: Long): Int {
        var removed = 0
        val iterator = entries.entries.iterator()
        while (iterator.hasNext()) {
            if (nowMonotonic >= iterator.next().value.expiresAtMonotonicMillis) {
                iterator.remove()
                removed++
            }
        }
        return removed
    }

    private fun evictOldestIfFull() {
        while (entries.size >= policy.maxCacheEntries) {
            val oldestKey = entries.keys.firstOrNull() ?: break
            entries.remove(oldestKey)
        }
    }
}
