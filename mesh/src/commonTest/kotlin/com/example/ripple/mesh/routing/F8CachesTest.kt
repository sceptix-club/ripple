package com.example.ripple.mesh.routing

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class F8CachesTest {

    @Test
    fun identifiersCopyDefensivelyAndCompareByValue() {
        val rawNode = ByteArray(16) { it.toByte() }
        val rawMsg = ByteArray(16) { (it + 20).toByte() }
        val rawNeighbour = ByteArray(16) { (it + 40).toByte() }

        val node1 = F8NodeId(rawNode)
        val node2 = F8NodeId(rawNode.copyOf())
        rawNode[0] = 0x7F
        val returnedNode = node1.toByteArray()
        returnedNode[1] = 0x7E

        val msg1 = F8MessageId(rawMsg)
        val msg2 = F8MessageId(rawMsg.copyOf())
        rawMsg[0] = 0x7F

        val n1 = F8NeighbourId(rawNeighbour)
        val n2 = F8NeighbourId(rawNeighbour.copyOf())
        rawNeighbour[0] = 0x7F

        assertEquals(node1, node2)
        assertEquals(node1.hashCode(), node2.hashCode())
        assertEquals(0.toByte(), node1.toByteArray()[0])
        assertEquals(1.toByte(), node1.toByteArray()[1])
        assertEquals(msg1, msg2)
        assertEquals(n1, n2)
        assertNotEquals(node1, F8NodeId(ByteArray(16) { 0x55 }))
        assertFailsWith<IllegalArgumentException> { F8NodeId(ByteArray(0)) }
        assertFailsWith<IllegalArgumentException> { F8MessageId(ByteArray(0)) }
        assertFailsWith<IllegalArgumentException> { F8NeighbourId(ByteArray(0)) }
    }

    @Test
    fun reversePathPreservesOriginalIngressAndExpiryOnDuplicateData() {
        val clock = FakeF8Clock()
        val cache = F8ReversePathCache(clock)
        val key = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("M1"))
        val b = testNeighbourId("B")
        val d = testNeighbourId("D")
        val expiresAt = clock.currentEpochSeconds() + 600L

        assertTrue(cache.recordFirstReceipt(key, b, expiresAt))
        clock.advanceSeconds(10L)
        assertFalse(cache.recordFirstReceipt(key, d, clock.currentEpochSeconds() + 600L))

        assertEquals(F8CacheLookup.Hit(b), cache.lookup(key))

        // Must survive past 60s and expire at original 600s packet expiry, not extended to 610s.
        clock.advanceSeconds(60L)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(key))
        clock.advanceSeconds(529L)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(key))
        clock.advanceSeconds(1L)
        assertEquals(F8CacheLookup.Expired, cache.lookup(key))
        assertEquals(F8CacheLookup.Missing, cache.lookup(key))
    }

    @Test
    fun reversePathRetainsUntilPacketExpiryUsingMonotonicTime() {
        val clock = FakeF8Clock()
        val cache = F8ReversePathCache(clock)
        val shortKey = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("SHORT"))
        val longKey = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("LONG"))
        val expiredKey = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("OLD"))
        val b = testNeighbourId("B")

        assertFalse(cache.recordFirstReceipt(expiredKey, b, clock.currentEpochSeconds()))
        assertFalse(cache.recordFirstReceipt(expiredKey, b, clock.currentEpochSeconds() - 1L))
        assertEquals(0, cache.size)

        assertTrue(cache.recordFirstReceipt(shortKey, b, clock.currentEpochSeconds() + 5L))
        assertTrue(cache.recordFirstReceipt(longKey, b, clock.currentEpochSeconds() + 180L))

        // Jump wall clock backward to verify monotonic timer governs expiry after receipt.
        clock.shiftWallClockMillis(-120_000L)

        clock.advanceMillis(4_999L)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(shortKey))
        clock.advanceMillis(1L)
        assertEquals(F8CacheLookup.Expired, cache.lookup(shortKey))

        // Long packet entry stays valid past 60s until its own 180s expiry.
        clock.advanceMillis(60_000L)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(longKey))
        clock.advanceMillis(114_999L)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(longKey))
        clock.advanceMillis(1L)
        assertEquals(F8CacheLookup.Expired, cache.lookup(longKey))
    }

    @Test
    fun reversePathEnforces512EntryCapacityAndPurgesExpiredFirst() {
        val clock = FakeF8Clock()
        val cache = F8ReversePathCache(clock)
        val src = testNodeId("A")
        val dst = testNodeId("C")
        val b = testNeighbourId("B")
        val expiresAt = clock.currentEpochSeconds() + 120L

        val firstKey = F8ReversePathKey(src, dst, testMessageId("M0"))
        assertTrue(cache.recordFirstReceipt(firstKey, b, expiresAt))
        for (i in 1 until 512) {
            val key = F8ReversePathKey(src, dst, testMessageId("M$i"))
            assertTrue(cache.recordFirstReceipt(key, b, expiresAt))
        }
        assertEquals(512, cache.size)

        val overflowKey = F8ReversePathKey(src, dst, testMessageId("M512"))
        assertTrue(cache.recordFirstReceipt(overflowKey, b, expiresAt))
        assertEquals(512, cache.size)
        assertEquals(F8CacheLookup.Missing, cache.lookup(firstKey))
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(overflowKey))

        // Insert a short-lived entry, let it expire, and confirm inserting another keeps 512 live entries.
        val expiringKey = F8ReversePathKey(src, dst, testMessageId("EXP"))
        val keptKey = F8ReversePathKey(src, dst, testMessageId("M1"))
        assertTrue(cache.recordFirstReceipt(expiringKey, b, clock.currentEpochSeconds() + 2L))
        assertEquals(512, cache.size)
        // Inserting expiringKey evicted M1 (oldest live). Advance past expiringKey's 2s expiry.
        assertEquals(F8CacheLookup.Missing, cache.lookup(keptKey))
        clock.advanceSeconds(2L)
        val replacement = F8ReversePathKey(src, dst, testMessageId("M513"))
        assertTrue(cache.recordFirstReceipt(replacement, b, clock.currentEpochSeconds() + 120L))
        assertEquals(512, cache.size)
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(testMessageId("M2").let { F8ReversePathKey(src, dst, it) }))
    }

    @Test
    fun routeHintCacheEnforces512EntryCapacityAndSixtySecondExpiry() {
        val clock = FakeF8Clock()
        val cache = F8RouteHintCache(clock)
        val b = testNeighbourId("B")
        val d = testNeighbourId("D")

        for (i in 0 until 512) {
            cache.record(testNodeId("D$i"), b)
        }
        assertEquals(512, cache.size)

        // Refresh D0 so D1 becomes oldest.
        clock.advanceMillis(1_000L)
        cache.record(testNodeId("D0"), d)
        cache.record(testNodeId("D512"), b)

        assertEquals(512, cache.size)
        assertEquals(F8CacheLookup.Hit(d), cache.lookup(testNodeId("D0")))
        assertEquals(F8CacheLookup.Missing, cache.lookup(testNodeId("D1")))
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(testNodeId("D512")))

        // D2..D511 expire at t=60_000ms; D0 and D512 expire at t=61_000ms.
        clock.advanceMillis(59_000L)
        assertEquals(F8CacheLookup.Expired, cache.lookup(testNodeId("D2")))
        assertEquals(2, cache.size)
        assertEquals(F8CacheLookup.Hit(d), cache.lookup(testNodeId("D0")))
        assertEquals(F8CacheLookup.Hit(b), cache.lookup(testNodeId("D512")))

        clock.advanceMillis(1_000L)
        assertEquals(F8CacheLookup.Expired, cache.lookup(testNodeId("D0")))
        assertEquals(0, cache.size)
    }

    @Test
    fun neighbourInvalidationRemovesOnlyAffectedEntriesAndPolicyBoundsAreEnforced() {
        val clock = FakeF8Clock()
        val reverseCache = F8ReversePathCache(clock)
        val routeCache = F8RouteHintCache(clock)
        val b = testNeighbourId("B")
        val d = testNeighbourId("D")
        val expiresAt = clock.currentEpochSeconds() + 60L

        val keyViaB = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("MB"))
        val keyViaD = F8ReversePathKey(testNodeId("A"), testNodeId("C"), testMessageId("MD"))
        reverseCache.recordFirstReceipt(keyViaB, b, expiresAt)
        reverseCache.recordFirstReceipt(keyViaD, d, expiresAt)
        routeCache.record(testNodeId("C"), b)
        routeCache.record(testNodeId("E"), d)

        assertEquals(1, reverseCache.invalidateNeighbour(b))
        assertEquals(1, routeCache.invalidateNeighbour(b))

        assertEquals(F8CacheLookup.Missing, reverseCache.lookup(keyViaB))
        assertEquals(F8CacheLookup.Hit(d), reverseCache.lookup(keyViaD))
        assertEquals(F8CacheLookup.Missing, routeCache.lookup(testNodeId("C")))
        assertEquals(F8CacheLookup.Hit(d), routeCache.lookup(testNodeId("E")))

        assertFailsWith<IllegalArgumentException> { F8Policy(maxCacheEntries = 513) }
        assertFailsWith<IllegalArgumentException> { F8Policy(maxRouteTtlMillis = 60_001L) }
        assertFailsWith<IllegalArgumentException> { F8Policy(maxRetryBypassTtlMillis = 600_001L) }
        assertFailsWith<IllegalArgumentException> { F8Policy(maxHops = 5) }
    }
}
