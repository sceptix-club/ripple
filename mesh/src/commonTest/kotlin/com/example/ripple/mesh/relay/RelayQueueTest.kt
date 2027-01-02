package com.example.ripple.mesh.relay

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertTrue

class RelayQueueTest {

    private class FakeRelayClock(
        private var monotonic: Long = 10_000L,
        private var epoch: Long = 1_700_000_000_000L,
    ) : RelayClock {
        override fun monotonicMillis(): Long = monotonic
        override fun epochMillis(): Long = epoch
        fun currentEpochSeconds(): Long = epoch / 1_000L
        fun advanceMillis(delta: Long) {
            require(delta >= 0L)
            monotonic += delta
            epoch += delta
        }
        fun advanceSeconds(delta: Long) = advanceMillis(delta * 1_000L)
        fun shiftWallClockMillis(delta: Long) {
            epoch += delta
        }
    }

    private class FakeHandle(
        val id: String,
        val hopsLeft: Int,
        val seenPeers: MutableSet<String> = LinkedHashSet(),
    )

    private class FakePinTracker : RelayPinListener {
        val pinned = LinkedHashSet<Any>()
        val unpinnedEvents = mutableListOf<Any>()
        override fun onPinned(forwardingHandle: Any) {
            pinned.add(forwardingHandle)
        }
        override fun onUnpinned(forwardingHandle: Any) {
            pinned.remove(forwardingHandle)
            unpinnedEvents.add(forwardingHandle)
        }
    }

    private fun hold(
        clock: FakeRelayClock,
        handle: Any = FakeHandle("h", hopsLeft = 3),
        kind: RelayPacketKind = RelayPacketKind.DATA,
        size: Int = 64,
        hopsLeft: Int = 3,
        lifetimeSeconds: Long = 300L,
        isLocalOrigin: Boolean = false,
        payloadByte: Byte = 0x2A,
    ): RelayHoldRequest = RelayHoldRequest(
        forwardingHandle = handle,
        kind = kind,
        frameBytes = ByteArray(size) { payloadByte },
        hopsLeft = hopsLeft,
        expiresAtEpochSeconds = clock.currentEpochSeconds() + lifetimeSeconds,
        isLocalOrigin = isLocalOrigin,
    )

    @Test
    fun enforcesTotalCapsAndAckReservationsStrictly() {
        val clock = FakeRelayClock()
        val queue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED })

        // Fill DATA to 56 slots (leaves 8 slots strictly reserved for ACKs).
        for (i in 0 until 56) {
            assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, size = 100)))
        }
        val dataSlotFull = assertIs<RelayEnqueueResult.Rejected>(queue.enqueue(hold(clock, size = 100)))
        assertEquals(RelayDropReason.DATA_SLOT_LIMIT, dataSlotFull.reason)

        // All 8 reserved ACK slots remain usable.
        for (i in 0 until 8) {
            assertIs<RelayEnqueueResult.Enqueued>(
                queue.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 100)),
            )
        }
        val totalSlotFull = assertIs<RelayEnqueueResult.Rejected>(
            queue.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 100)),
        )
        assertEquals(RelayDropReason.CAPACITY_TOTAL_FRAMES, totalSlotFull.reason)
        assertEquals(64, queue.counters().currentTotalFrames)
        assertEquals(56, queue.counters().currentDataFrames)
        assertEquals(8, queue.counters().currentAckFrames)
        assertEquals(1L, queue.counters().rejectedDataCapacity)
        assertEquals(1L, queue.counters().rejectedTotalCapacity)

        // Byte limits: DATA capped at 224 KiB (229,376 B); ACKs get the reserved 32 KiB (32,768 B).
        val byteQueue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED })
        for (i in 0 until 28) {
            assertIs<RelayEnqueueResult.Enqueued>(byteQueue.enqueue(hold(clock, size = 8_192)))
        }
        assertEquals(229_376L, byteQueue.counters().currentDataBytes)
        val dataByteFull = assertIs<RelayEnqueueResult.Rejected>(byteQueue.enqueue(hold(clock, size = 1)))
        assertEquals(RelayDropReason.DATA_BYTE_LIMIT, dataByteFull.reason)

        for (i in 0 until 4) {
            assertIs<RelayEnqueueResult.Enqueued>(
                byteQueue.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 8_192)),
            )
        }
        assertEquals(262_144L, byteQueue.counters().currentTotalBytes)
        val totalByteFull = assertIs<RelayEnqueueResult.Rejected>(
            byteQueue.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 1)),
        )
        assertEquals(RelayDropReason.CAPACITY_TOTAL_BYTES, totalByteFull.reason)

        // ACKs may also use otherwise-unused capacity up to full 64 frames / 256 KiB.
        val ackOnlyFrames = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED })
        for (i in 0 until 64) {
            assertIs<RelayEnqueueResult.Enqueued>(
                ackOnlyFrames.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 100)),
            )
        }
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.CAPACITY_TOTAL_FRAMES),
            ackOnlyFrames.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 100)),
        )

        val ackOnlyBytes = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED })
        for (i in 0 until 32) {
            assertIs<RelayEnqueueResult.Enqueued>(
                ackOnlyBytes.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 8_192)),
            )
        }
        assertEquals(262_144L, ackOnlyBytes.counters().currentAckBytes)
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.CAPACITY_TOTAL_BYTES),
            ackOnlyBytes.enqueue(hold(clock, kind = RelayPacketKind.ACK, size = 1)),
        )
    }

    @Test
    fun holdingWindowUsesShorterOf120SecondsOrPacketExpiryOnMonotonicTime() {
        val clock = FakeRelayClock()
        val seen = mutableListOf<Any>()
        val queue = RelayQueue(clock, forwarder = {
            seen.add(it.forwardingHandle)
            RelayForwardOutcome.HANDED_OFF
        })

        val shortHandle = FakeHandle("short", 2)
        val longHandle = FakeHandle("long", 2)
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, handle = shortHandle, lifetimeSeconds = 30L)))
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, handle = longHandle, lifetimeSeconds = 600L)))

        // Shift wall clock backward to verify monotonic timer governs holding window.
        clock.shiftWallClockMillis(-300_000L)

        clock.advanceMillis(29_999L)
        assertEquals(2, queue.counters().currentTotalFrames)
        clock.advanceMillis(1L)
        assertEquals(1, queue.counters().currentTotalFrames)

        clock.advanceMillis(89_999L)
        assertEquals(1, queue.counters().currentTotalFrames)
        clock.advanceMillis(1L)
        assertEquals(0, queue.counters().currentTotalFrames)
        assertEquals(2L, queue.counters().expiredRemovedCount)

        // Drain after expiry forwards nothing.
        val report = queue.onNeighbourJoined()
        assertEquals(0, report.attempted)
        assertTrue(seen.isEmpty())

        // Already-expired packet rejected on enqueue.
        val expiredRes = assertIs<RelayEnqueueResult.Rejected>(queue.enqueue(hold(clock, lifetimeSeconds = 0L)))
        assertEquals(RelayDropReason.EXPIRED, expiredRes.reason)
        assertEquals(1L, queue.counters().rejectedExpired)

        // Overflow-safe extreme expiry boundary caps at 120s without wrapping.
        val extreme = RelayHoldRequest(
            forwardingHandle = FakeHandle("extreme", 2),
            kind = RelayPacketKind.DATA,
            frameBytes = byteArrayOf(1),
            hopsLeft = 2,
            expiresAtEpochSeconds = Long.MAX_VALUE,
        )
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(extreme))
        clock.advanceSeconds(119L)
        assertEquals(1, queue.counters().currentTotalFrames)
        clock.advanceSeconds(1L)
        assertEquals(0, queue.counters().currentTotalFrames)

        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.EXPIRED),
            queue.enqueue(
                RelayHoldRequest(FakeHandle("min", 2), RelayPacketKind.DATA, byteArrayOf(1), 2, Long.MIN_VALUE),
            ),
        )
    }

    @Test
    fun rejectsZeroHopNonLocalPacketsAndInvalidInputs() {
        val clock = FakeRelayClock()
        val pins = FakePinTracker()
        val queue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED }, pinListener = pins)

        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.HOP_LIMIT),
            queue.enqueue(hold(clock, hopsLeft = 0, isLocalOrigin = false)),
        )
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.INVALID_HOPS),
            queue.enqueue(hold(clock, hopsLeft = -1)),
        )
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.INVALID_HOPS),
            queue.enqueue(hold(clock, hopsLeft = 5)),
        )
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.INVALID_FRAME),
            queue.enqueue(hold(clock, size = 0)),
        )
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.OVERSIZED_FRAME),
            queue.enqueue(hold(clock, kind = RelayPacketKind.DATA, size = 229_377)),
        )
        assertTrue(pins.pinned.isEmpty())

        // Local-origin entry with hopsLeft == 0 is not blocked by non-local rule.
        assertIs<RelayEnqueueResult.Enqueued>(
            queue.enqueue(hold(clock, kind = RelayPacketKind.ACK, hopsLeft = 0, isLocalOrigin = true)),
        )

        // Duplicate handle is rejected without double-pinning.
        val sharedHandle = FakeHandle("dup", 3)
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, handle = sharedHandle)))
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.DUPLICATE_HANDLE),
            queue.enqueue(hold(clock, handle = sharedHandle)),
        )
        assertEquals(1L, queue.counters().rejectedDuplicateHandle)
        assertEquals(2, pins.pinned.size)
    }

    @Test
    fun purgesExpiredEntryBeforeDuplicateHandleCheck() {
        val clock = FakeRelayClock()
        val pins = FakePinTracker()
        val queue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED }, pinListener = pins)
        val handle = FakeHandle("reused-after-expiry", 3)

        val first = assertIs<RelayEnqueueResult.Enqueued>(
            queue.enqueue(hold(clock, handle = handle, lifetimeSeconds = 10L)),
        )
        assertEquals(setOf<Any>(handle), pins.pinned)

        clock.advanceSeconds(10L)

        val second = assertIs<RelayEnqueueResult.Enqueued>(
            queue.enqueue(hold(clock, handle = handle, lifetimeSeconds = 60L)),
        )
        assertTrue(second.entry.sequence > first.entry.sequence)
        assertEquals(setOf<Any>(handle), pins.pinned)
        assertEquals(listOf<Any>(handle), pins.unpinnedEvents)
        assertEquals(1, queue.counters().currentTotalFrames)
        assertEquals(1L, queue.counters().expiredRemovedCount)
        assertEquals(0L, queue.counters().rejectedDuplicateHandle)
        assertEquals(2L, queue.counters().enqueuedData)
    }

    @Test
    fun preservesStrictFifoOrderingAcrossDataAndAckEntries() {
        val clock = FakeRelayClock()
        val order = mutableListOf<String>()
        var blockThird = true
        val queue = RelayQueue(clock, forwarder = { entry ->
            val h = entry.forwardingHandle as FakeHandle
            order.add(h.id)
            if (h.id == "d2" && blockThird) RelayForwardOutcome.STILL_BLOCKED else RelayForwardOutcome.HANDED_OFF
        })

        // Interleave DATA and ACK; ACK must NOT jump ahead of earlier DATA.
        queue.enqueue(hold(clock, handle = FakeHandle("d1", 3), kind = RelayPacketKind.DATA))
        queue.enqueue(hold(clock, handle = FakeHandle("a1", 3), kind = RelayPacketKind.ACK))
        queue.enqueue(hold(clock, handle = FakeHandle("d2", 2), kind = RelayPacketKind.DATA))
        queue.enqueue(hold(clock, handle = FakeHandle("a2", 2), kind = RelayPacketKind.ACK))

        val firstDrain = queue.onNeighbourJoined()
        assertEquals(listOf("d1", "a1", "d2", "a2"), order)
        assertEquals(RelayDrainReport(attempted = 4, handedOff = 3, stillBlocked = 1, expiredRemoved = 0, terminalRemoved = 0), firstDrain)

        // Still-blocked d2 remains queued and retries on capacity return.
        order.clear()
        blockThird = false
        queue.enqueue(hold(clock, handle = FakeHandle("a3", 3), kind = RelayPacketKind.ACK))
        val secondDrain = queue.onCapacityReturned()
        assertEquals(listOf("d2", "a3"), order)
        assertEquals(RelayDrainReport(attempted = 2, handedOff = 2, stillBlocked = 0, expiredRemoved = 0, terminalRemoved = 0), secondDrain)
        assertEquals(0, queue.counters().currentTotalFrames)
    }

    @Test
    fun purgesExpiredEntriesBeforeCapacityCheck() {
        val clock = FakeRelayClock()
        val pins = FakePinTracker()
        val queue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED }, pinListener = pins)

        val expiring = FakeHandle("exp", 3)
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, handle = expiring, size = 100, lifetimeSeconds = 10L)))
        for (i in 1 until 56) {
            assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, size = 100, lifetimeSeconds = 300L)))
        }
        assertEquals(
            RelayEnqueueResult.Rejected(RelayDropReason.DATA_SLOT_LIMIT),
            queue.enqueue(hold(clock, size = 100)),
        )

        // Advance past expiring entry's lifetime; new enqueue purges it first and succeeds.
        clock.advanceSeconds(10L)
        assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(hold(clock, size = 100, lifetimeSeconds = 300L)))
        assertFalse(expiring in pins.pinned)
        assertEquals(56, queue.counters().currentDataFrames)
        assertEquals(1L, queue.counters().expiredRemovedCount)
        assertEquals(1L, queue.counters().rejectedDataCapacity)
    }

    @Test
    fun copiesFrameBytesDefensivelyAcrossEnqueueAndDrain() {
        val clock = FakeRelayClock()
        var observedDuringRetry: ByteArray? = null
        val queue = RelayQueue(clock, forwarder = { entry ->
            val bytes = entry.frameBytes()
            observedDuringRetry = bytes.copyOf()
            bytes[0] = 0x7F
            RelayForwardOutcome.STILL_BLOCKED
        })

        val original = byteArrayOf(1, 2, 3, 4)
        val req = RelayHoldRequest(FakeHandle("h", 3), RelayPacketKind.DATA, original, 3, clock.currentEpochSeconds() + 60L)
        original[0] = 99
        val enqueued = assertIs<RelayEnqueueResult.Enqueued>(queue.enqueue(req))
        val returned = enqueued.entry.frameBytes()
        returned[1] = 88

        queue.onNeighbourJoined()
        assertContentEquals(byteArrayOf(1, 2, 3, 4), observedDuringRetry)
        // Mutating entry bytes in forwarder must not affect subsequent retry copy.
        queue.onCapacityReturned()
        assertContentEquals(byteArrayOf(1, 2, 3, 4), observedDuringRetry)
    }

    @Test
    fun handlesPinUnpinTerminalOutcomesAndSessionStop() {
        val clock = FakeRelayClock()
        val pins = FakePinTracker()
        val hHop = FakeHandle("hop", 1)
        val hInactive = FakeHandle("inactive", 2)
        val hKeep = FakeHandle("keep", 3)

        val queue = RelayQueue(
            clock = clock,
            forwarder = { entry ->
                when ((entry.forwardingHandle as FakeHandle).id) {
                    "hop" -> RelayForwardOutcome.HOP_LIMIT
                    "inactive" -> RelayForwardOutcome.INACTIVE
                    else -> RelayForwardOutcome.STILL_BLOCKED
                }
            },
            pinListener = pins,
        )

        queue.enqueue(hold(clock, handle = hHop, hopsLeft = 1))
        queue.enqueue(hold(clock, handle = hInactive, hopsLeft = 2))
        queue.enqueue(hold(clock, handle = hKeep, hopsLeft = 3))
        assertEquals(3, pins.pinned.size)

        val report = queue.onNeighbourJoined()
        assertEquals(RelayDrainReport(attempted = 3, handedOff = 0, stillBlocked = 1, expiredRemoved = 0, terminalRemoved = 2), report)
        assertEquals(setOf<Any>(hKeep), pins.pinned)
        assertEquals(2L, queue.counters().terminalRemovedCount)

        // Session stop clears and unpins remaining retained entries.
        assertEquals(1, queue.onSessionStop())
        assertTrue(pins.pinned.isEmpty())
        assertEquals(0, queue.counters().currentTotalFrames)
        assertEquals(1L, queue.counters().sessionClearedCount)
    }

    @Test
    fun storeAndForwardAcceptanceScenarioCoversWindowTimeoutAndRestart() {
        // 1) Within holding window: disconnect A after B receives DATA, connect C, then return A for ACK.
        val clock = FakeRelayClock()
        val pins = FakePinTracker()
        val connectedToB = mutableSetOf("A")
        val cReceivedData = mutableListOf<FakeHandle>()
        val aReceivedAck = mutableListOf<FakeHandle>()
        val f7History = mutableMapOf<FakeHandle, Boolean>()

        lateinit var bQueue: RelayQueue
        bQueue = RelayQueue(
            clock = clock,
            forwarder = { entry ->
                val h = entry.forwardingHandle as FakeHandle
                // Must rerun retained copy directly without re-ingesting as duplicate.
                assertTrue(h in f7History, "Retained handle must still exist in F7 history")
                val target = if (entry.kind == RelayPacketKind.DATA) "C" else "A"
                if (target in connectedToB && target !in h.seenPeers) {
                    h.seenPeers.add(target)
                    if (entry.kind == RelayPacketKind.DATA) {
                        cReceivedData.add(h)
                    } else {
                        aReceivedAck.add(h)
                    }
                    RelayForwardOutcome.HANDED_OFF
                } else {
                    RelayForwardOutcome.STILL_BLOCKED
                }
            },
            pinListener = pins,
        )

        val dataHandle = FakeHandle("data-1", hopsLeft = 3, seenPeers = mutableSetOf("A"))
        f7History[dataHandle] = true
        connectedToB.remove("A") // Disconnect A after B receives DATA.
        assertIs<RelayEnqueueResult.Enqueued>(
            bQueue.enqueue(hold(clock, handle = dataHandle, kind = RelayPacketKind.DATA, hopsLeft = 3, lifetimeSeconds = 300L)),
        )
        assertTrue(dataHandle in pins.pinned)

        // Connect C within holding window -> DATA forwarded preserving hop budget (3) and seen history.
        clock.advanceSeconds(60L)
        connectedToB.add("C")
        bQueue.onNeighbourJoined()
        assertEquals(listOf(dataHandle), cReceivedData)
        assertEquals(3, cReceivedData.single().hopsLeft)
        assertEquals(setOf("A", "C"), cReceivedData.single().seenPeers)
        assertFalse(dataHandle in pins.pinned)

        // C returns ACK while A is still disconnected -> B holds ACK.
        val ackHandle = FakeHandle("ack-1", hopsLeft = 3, seenPeers = mutableSetOf("C"))
        f7History[ackHandle] = true
        assertIs<RelayEnqueueResult.Enqueued>(
            bQueue.enqueue(hold(clock, handle = ackHandle, kind = RelayPacketKind.ACK, hopsLeft = 3, lifetimeSeconds = 240L)),
        )

        // Return A within holding window -> queued ACK handed off to A.
        clock.advanceSeconds(30L)
        connectedToB.add("A")
        bQueue.onNeighbourJoined()
        assertEquals(listOf(ackHandle), aReceivedAck)
        assertTrue(pins.pinned.isEmpty())
        assertEquals(0, bQueue.counters().currentTotalFrames)

        // 2) After timeout: expired retained DATA must not be forwarded when C connects.
        val expiredData = FakeHandle("data-exp", hopsLeft = 2, seenPeers = mutableSetOf("A"))
        f7History[expiredData] = true
        connectedToB.remove("C")
        bQueue.enqueue(hold(clock, handle = expiredData, kind = RelayPacketKind.DATA, hopsLeft = 2, lifetimeSeconds = 300L))
        clock.advanceSeconds(120L)
        connectedToB.add("C")
        cReceivedData.clear()
        val timeoutReport = bQueue.onNeighbourJoined()
        assertEquals(0, timeoutReport.handedOff)
        assertEquals(1, timeoutReport.expiredRemoved)
        assertTrue(cReceivedData.isEmpty())
        assertFalse(expiredData in pins.pinned)

        // 3) After simulated restart of B: fresh in-memory queue has zero retained entries and forwards nothing.
        val preRestartHandle = FakeHandle("data-pre-restart", hopsLeft = 3)
        bQueue.enqueue(hold(clock, handle = preRestartHandle, kind = RelayPacketKind.DATA, hopsLeft = 3, lifetimeSeconds = 300L))
        val forwardedAfterRestart = mutableListOf<Any>()
        val restartedQueue = RelayQueue(clock, forwarder = {
            forwardedAfterRestart.add(it.forwardingHandle)
            RelayForwardOutcome.HANDED_OFF
        })
        assertEquals(0, restartedQueue.counters().currentTotalFrames)
        assertEquals(0, restartedQueue.onNeighbourJoined().attempted)
        assertTrue(forwardedAfterRestart.isEmpty())
    }

    @Test
    fun policyRejectsBoundsOutsideSpecificationAndCountersExcludeSensitiveData() {
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(maxFrames = 65) }
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(maxBytes = 262_145L) }
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(reservedAckFrames = 64) }
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(reservedAckBytes = 262_144L) }
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(maxHoldMillis = 120_001L) }
        assertFailsWith<IllegalArgumentException> { RelayQueuePolicy(maxHops = 5) }

        val clock = FakeRelayClock()
        val queue = RelayQueue(clock, forwarder = { RelayForwardOutcome.STILL_BLOCKED })
        val secretHandle = FakeHandle("SECRET-PEER-ID", 3)
        val req = RelayHoldRequest(
            forwardingHandle = secretHandle,
            kind = RelayPacketKind.DATA,
            frameBytes = "SECRET-PAYLOAD".encodeToByteArray(),
            hopsLeft = 3,
            expiresAtEpochSeconds = clock.currentEpochSeconds() + 60L,
        )
        queue.enqueue(req)
        val rendered = queue.counters().toString()
        assertFalse("SECRET-PAYLOAD" in rendered)
        assertFalse("SECRET-PEER-ID" in rendered)
        assertFalse("SECRET-PAYLOAD" in req.toString())
        assertFalse("SECRET-PEER-ID" in req.toString())
    }
}
