package com.example.ripple.mesh.routing

/**
 * Bounded route-hint cache mapping a destination [F8NodeId] to the next-hop
 * [F8NeighbourId] learned from a verified matching ACK at the origin.
 *
 * Rules:
 * - Expires entries after [F8Policy.maxRouteTtlMillis] (default 60s) on monotonic time.
 * - Enforces [F8Policy.maxCacheEntries] (default 512), purging expired entries before evicting oldest.
 * - Updating an existing destination refreshes its expiry and moves it to the newest position.
 * - Invalidates all entries pointing to a disconnected neighbour.
 *
 * Not thread-safe; callers serialize access on the router's single event loop / mutex.
 */
class F8RouteHintCache(
    private val clock: F8Clock,
    private val policy: F8Policy = F8Policy(),
) {
    private data class Entry(
        val nextHop: F8NeighbourId,
        val expiresAtMonotonicMillis: Long,
    )

    private val entries = LinkedHashMap<F8NodeId, Entry>()

    /** Current number of stored entries (expired entries purged on [purgeExpired], reads, and writes). */
    val size: Int
        get() = entries.size

    /** Stores or refreshes a learned next-hop hint for [destinationId]. */
    fun record(destinationId: F8NodeId, nextHop: F8NeighbourId) {
        val nowMonotonic = clock.monotonicMillis()
        purgeExpiredAt(nowMonotonic)

        entries.remove(destinationId)
        evictOldestIfFull()

        val expiresAtMonotonic = F8TimeMath.safeAddMillis(nowMonotonic, policy.maxRouteTtlMillis)
        entries[destinationId] = Entry(
            nextHop = nextHop,
            expiresAtMonotonicMillis = expiresAtMonotonic,
        )
    }

    /** Looks up the cached hint for [destinationId], distinguishing missing vs newly expired. */
    fun lookup(destinationId: F8NodeId): F8CacheLookup<F8NeighbourId> {
        val nowMonotonic = clock.monotonicMillis()
        val entry = entries[destinationId]
        val result = when {
            entry == null -> F8CacheLookup.Missing
            nowMonotonic >= entry.expiresAtMonotonicMillis -> {
                entries.remove(destinationId)
                F8CacheLookup.Expired
            }
            else -> F8CacheLookup.Hit(entry.nextHop)
        }
        purgeExpiredAt(nowMonotonic)
        return result
    }

    /** Removes the cached hint for [destinationId]. Returns true if an entry was removed. */
    fun remove(destinationId: F8NodeId): Boolean {
        purgeExpiredAt(clock.monotonicMillis())
        return entries.remove(destinationId) != null
    }

    /**
     * Removes the cached hint for [destinationId] only if it matches [expectedNextHop].
     * Prevents a late timeout from clearing a newer route learned through a different neighbour.
     */
    fun removeIfMatches(destinationId: F8NodeId, expectedNextHop: F8NeighbourId): Boolean {
        purgeExpiredAt(clock.monotonicMillis())
        val entry = entries[destinationId] ?: return false
        if (entry.nextHop != expectedNextHop) return false
        entries.remove(destinationId)
        return true
    }

    /** Removes all hints whose next hop equals [neighbourId]. */
    fun invalidateNeighbour(neighbourId: F8NeighbourId): Int {
        purgeExpiredAt(clock.monotonicMillis())
        var removed = 0
        val iterator = entries.entries.iterator()
        while (iterator.hasNext()) {
            if (iterator.next().value.nextHop == neighbourId) {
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
