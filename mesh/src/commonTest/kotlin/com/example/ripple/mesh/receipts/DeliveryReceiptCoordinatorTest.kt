package com.example.ripple.mesh.receipts

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

class DeliveryReceiptCoordinatorTest {

    private class FakeF10Clock(
        private var monotonic: Long = 10_000L,
        private var epoch: Long = 1_700_000_000_000L,
    ) : F10Clock {
        override fun monotonicMillis(): Long = monotonic
        override fun epochMillis(): Long = epoch
        fun currentEpochSeconds(): Long = epoch / 1_000L
        fun advanceMillis(delta: Long) {
            require(delta >= 0L)
            monotonic += delta
            epoch += delta
        }
        fun advanceSeconds(delta: Long) = advanceMillis(delta * 1_000L)
    }

    /**
     * In-memory **TEST DOUBLE** simulating durable `(sourceId, messageId)` acceptance
     * across restarts plus fault injection. Does **not** prove real SQLDelight/SQLCipher
     * or OS process-restart disk durability.
     */
    private class FakeDeliverySink : F10DeliverySink {
        private val accepted = LinkedHashMap<F10DeliveryKey, Long>()
        var nextOutcome: F10SinkOutcome? = null
        var throwOnAccept: Boolean = false
        var acceptCalls: Int = 0
        var durableCommits: Int = 0

        override fun accept(
            key: F10DeliveryKey,
            protectedPayload: ByteArray,
            expiresAtEpochSeconds: Long,
        ): F10SinkOutcome {
            acceptCalls++
            if (throwOnAccept) error("simulated disk failure")
            nextOutcome?.let { return it }
            return if (key in accepted) {
                F10SinkOutcome.ALREADY_ACCEPTED
            } else {
                accepted[key] = expiresAtEpochSeconds
                durableCommits++
                F10SinkOutcome.ACCEPTED
            }
        }

        fun snapshot(): Map<F10DeliveryKey, Long> = LinkedHashMap(accepted)
        fun restoreFrom(snapshot: Map<F10DeliveryKey, Long>) {
            accepted.clear()
            accepted.putAll(snapshot)
        }
    }

    private class FakeReceiptCrypto(
        var verifyEnvelopeResult: Boolean = true,
        var verifyReceiptResult: Boolean = true,
        var throwOnVerify: Boolean = false,
        var createReceiptBytes: ByteArray? = byteArrayOf(0xA, 0xC, 0xE),
        var throwOnCreateReceipt: Boolean = false,
    ) : F10ReceiptCrypto {
        override fun verifyEnvelope(packet: F10InboundPacket): Boolean {
            if (throwOnVerify) error("crypto verify error")
            return verifyEnvelopeResult
        }

        override fun createProtectedReceipt(
            ackSourceId: F10NodeId,
            ackDestinationId: F10NodeId,
            messageId: F10MessageId,
            createdAtEpochSeconds: Long,
            expiresAtEpochSeconds: Long,
        ): ByteArray? {
            if (throwOnCreateReceipt) error("crypto sign error")
            return createReceiptBytes?.copyOf()
        }

        override fun verifyReceipt(
            packet: F10InboundPacket,
            expectedSender: F10NodeId,
            expectedReceiver: F10NodeId,
            expectedMessageId: F10MessageId,
        ): Boolean {
            if (throwOnVerify) error("receipt verify error")
            return verifyReceiptResult &&
                packet.sourceId == expectedSender &&
                packet.destinationId == expectedReceiver &&
                packet.messageId == expectedMessageId
        }
    }

    private class RecordingFeedback : F10RouteFeedback {
        val verifiedAcks = mutableListOf<Triple<F10NodeId, F10MessageId, F10NodeId?>>()
        val timeouts = mutableListOf<Triple<F10NodeId, F10MessageId, F10NodeId?>>()
        val clearedBypasses = mutableListOf<Pair<F10NodeId, F10MessageId>>()
        override fun onVerifiedMatchingAck(senderId: F10NodeId, messageId: F10MessageId, incomingNeighbourId: F10NodeId?) {
            verifiedAcks.add(Triple(senderId, messageId, incomingNeighbourId))
        }
        override fun onReceiptTimeout(destinationId: F10NodeId, messageId: F10MessageId, failedNextHop: F10NodeId?) {
            timeouts.add(Triple(destinationId, messageId, failedNextHop))
        }
        override fun clearRetryBypass(destinationId: F10NodeId, messageId: F10MessageId) {
            clearedBypasses.add(destinationId to messageId)
        }
    }

    private class RecordingOutboxHook : F10OutboxHook {
        val attempts = mutableListOf<Triple<F10SendKey, Int, Long>>()
        val released = mutableListOf<F10SendKey>()
        val terminals = mutableListOf<Triple<F10SendKey, F10DeliveryState, Int>>()
        override fun onAttemptRecorded(key: F10SendKey, attemptCount: Int, nextRetryAtEpochMillis: Long) {
            attempts.add(Triple(key, attemptCount, nextRetryAtEpochMillis))
        }
        override fun onRoundReleased(key: F10SendKey) {
            released.add(key)
        }
        override fun onTerminal(key: F10SendKey, state: F10DeliveryState, attemptCount: Int, terminatedAtEpochMillis: Long) {
            terminals.add(Triple(key, state, attemptCount))
        }
    }

    private class RecordingEvents : F10EventListener {
        val delivery = mutableListOf<F10DeliveryEvent>()
        val diagnostics = mutableListOf<F10DiagnosticEvent>()
        override fun onDeliveryEvent(event: F10DeliveryEvent) {
            delivery.add(event)
        }
        override fun onDiagnosticEvent(event: F10DiagnosticEvent) {
            diagnostics.add(event)
        }
    }

    private fun nodeId(label: String): F10NodeId = F10NodeId(padded16(label, 0x01))
    private fun messageId(label: String): F10MessageId = F10MessageId(padded16(label, 0x02))
    private fun attemptId(seq: Int): F10AttemptId = F10AttemptId(ByteArray(16) { (seq + it).toByte() })

    private fun padded16(label: String, tag: Byte): ByteArray {
        val out = ByteArray(16)
        out[0] = tag
        val encoded = label.encodeToByteArray()
        encoded.copyInto(out, destinationOffset = 1, startIndex = 0, endIndex = minOf(encoded.size, 15))
        return out
    }

    private fun seqAttemptGenerator(start: Int = 1): F10AttemptIdGenerator {
        var next = start
        return F10AttemptIdGenerator { attemptId(next++) }
    }

    private fun makeInbound(
        kind: F10PacketKind,
        src: F10NodeId,
        dst: F10NodeId,
        msg: F10MessageId,
        attempt: F10AttemptId,
        createdAt: Long,
        expiresAt: Long,
        hopsLeft: Int = 2,
        payload: ByteArray = byteArrayOf(1, 2, 3),
        incomingNeighbour: F10NodeId? = null,
    ) = F10InboundPacket(kind, src, dst, msg, attempt, createdAt, expiresAt, hopsLeft, payload, incomingNeighbour)

    @Test
    fun lostAckRetryProducesOneDurableAcceptanceRepeatAckAndSingleTerminalEvent() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val b = nodeId("B")
        val c = nodeId("C")
        val m1 = messageId("M1")
        val key = F10SendKey(a, c, m1)

        val sink = FakeDeliverySink()
        val senderEvents = RecordingEvents()
        val senderFeedback = RecordingFeedback()
        val senderOutbox = RecordingOutboxHook()

        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            routeFeedback = senderFeedback,
            outboxHook = senderOutbox,
            eventListener = senderEvents,
        )
        var receiver = DeliveryReceiptCoordinator(
            localNodeId = c,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(start = 100),
            deliverySink = sink,
            receiptCrypto = FakeReceiptCrypto(),
        )

        val createdAt = clock.currentEpochSeconds()
        val expiresAt = createdAt + 600L
        assertEquals(F10RegisterResult.REGISTERED, sender.registerSend(key, createdAt, expiresAt))
        assertTrue(sender.isAwaitingAck(c, m1))

        // Round 1: C accepts durably and returns ACK, which is lost on the mesh.
        val round1 = sender.pollDueRounds().single()
        sender.onFrameWriteCompleted(key, round1.attemptId, targetNeighbourId = b)
        assertEquals(1, sender.getSend(key)!!.attemptCount)

        val firstData = makeInbound(F10PacketKind.DATA, a, c, m1, round1.attemptId, createdAt, expiresAt)
        val firstAckResult = assertIs<F10InboundDataResult.AckReady>(receiver.handleInboundData(firstData))
        assertFalse(firstAckResult.duplicateDelivery)
        assertEquals(c, firstAckResult.ack.sourceId)
        assertEquals(a, firstAckResult.ack.destinationId)
        assertEquals(m1, firstAckResult.ack.messageId)
        assertNotEquals(round1.attemptId, firstAckResult.ack.attemptId)
        assertEquals(expiresAt, firstAckResult.ack.expiresAtEpochSeconds)
        assertEquals(4, firstAckResult.ack.hopsLeft)
        assertEquals(1, sink.durableCommits)

        // Simulate receiver restart preserving durable sink snapshot.
        val restoredSink = FakeDeliverySink().also { it.restoreFrom(sink.snapshot()) }
        receiver = DeliveryReceiptCoordinator(
            localNodeId = c,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(start = 200),
            deliverySink = restoredSink,
            receiptCrypto = FakeReceiptCrypto(),
        )

        // Retry after 15s: C detects duplicate (AlreadyAccepted) and returns repeat protected ACK.
        clock.advanceSeconds(15L)
        val round2 = sender.pollDueRounds().single()
        assertNotEquals(round1.attemptId, round2.attemptId)
        sender.onFrameWriteCompleted(key, round2.attemptId, targetNeighbourId = b)
        assertEquals(2, sender.getSend(key)!!.attemptCount)

        val retryData = makeInbound(F10PacketKind.DATA, a, c, m1, round2.attemptId, createdAt, expiresAt)
        val repeatAckResult = assertIs<F10InboundDataResult.AckReady>(receiver.handleInboundData(retryData))
        assertTrue(repeatAckResult.duplicateDelivery)
        assertEquals(0, restoredSink.durableCommits)
        assertEquals(1, restoredSink.acceptCalls)
        assertEquals(expiresAt, repeatAckResult.ack.expiresAtEpochSeconds)

        // Origin confirms delivery on repeat ACK; duplicate ACK afterward is ignored.
        val inboundAck = makeInbound(
            F10PacketKind.ACK,
            repeatAckResult.ack.sourceId,
            repeatAckResult.ack.destinationId,
            repeatAckResult.ack.messageId,
            repeatAckResult.ack.attemptId,
            repeatAckResult.ack.createdAtEpochSeconds,
            repeatAckResult.ack.expiresAtEpochSeconds,
            payload = repeatAckResult.ack.protectedPayload(),
            incomingNeighbour = b,
        )
        assertEquals(F10InboundAckResult.Confirmed(key, attemptCount = 2), sender.handleInboundAck(inboundAck))
        assertFalse(sender.isAwaitingAck(c, m1))
        assertEquals(F10DeliveryState.DELIVERED, sender.getSend(key)!!.state)
        assertEquals(listOf(Triple<F10NodeId, F10MessageId, F10NodeId?>(c, m1, b)), senderFeedback.verifiedAcks)
        assertEquals(listOf(c to m1), senderFeedback.clearedBypasses)
        assertTrue(sender.pollDueRounds().isEmpty())

        // Repeat ACK must preserve terminal state and emit no second terminal event.
        assertEquals(
            F10InboundAckResult.IgnoredAlreadyTerminal(F10DeliveryState.DELIVERED),
            sender.handleInboundAck(inboundAck),
        )
        assertEquals(
            listOf(F10DeliveryState.QUEUED, F10DeliveryState.AWAITING_ACK, F10DeliveryState.DELIVERED),
            senderEvents.delivery.map { it.state },
        )
        assertEquals(1, senderOutbox.terminals.size)
        assertTrue(senderEvents.diagnostics.any { it is F10DiagnosticEvent.DuplicateAckIgnored })
    }

    @Test
    fun rejectsWrongSenderUnverifiedStaleLateAckAndNeverAcksAckOrFailedStorage() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val e = nodeId("E")
        val m1 = messageId("M1")
        val key = F10SendKey(a, c, m1)
        val createdAt = clock.currentEpochSeconds()
        val expiresAt = createdAt + 100L

        val sink = FakeDeliverySink()
        val crypto = FakeReceiptCrypto()
        val events = RecordingEvents()
        val sender = DeliveryReceiptCoordinator(a, clock, seqAttemptGenerator(), FakeDeliverySink(), crypto, eventListener = events)
        val receiver = DeliveryReceiptCoordinator(c, clock, seqAttemptGenerator(), sink, crypto)

        // Never ACK an ACK.
        assertEquals(
            F10InboundDataResult.IgnoredAckPacket,
            receiver.handleInboundData(makeInbound(F10PacketKind.ACK, a, c, m1, attemptId(1), createdAt, expiresAt)),
        )
        // Reject unverified DATA.
        crypto.verifyEnvelopeResult = false
        assertEquals(
            F10InboundDataResult.RejectedUnverified,
            receiver.handleInboundData(makeInbound(F10PacketKind.DATA, a, c, m1, attemptId(2), createdAt, expiresAt)),
        )
        crypto.verifyEnvelopeResult = true
        // No ACK on Rejected, StorageFailed, thrown sink error, or receipt signing failure.
        sink.nextOutcome = F10SinkOutcome.REJECTED
        assertEquals(
            F10InboundDataResult.NoAckRejected,
            receiver.handleInboundData(makeInbound(F10PacketKind.DATA, a, c, m1, attemptId(3), createdAt, expiresAt)),
        )
        sink.nextOutcome = F10SinkOutcome.STORAGE_FAILED
        assertEquals(
            F10InboundDataResult.NoAckStorageFailed,
            receiver.handleInboundData(makeInbound(F10PacketKind.DATA, a, c, m1, attemptId(4), createdAt, expiresAt)),
        )
        sink.nextOutcome = null
        sink.throwOnAccept = true
        assertEquals(
            F10InboundDataResult.NoAckStorageFailed,
            receiver.handleInboundData(makeInbound(F10PacketKind.DATA, a, c, m1, attemptId(5), createdAt, expiresAt)),
        )
        sink.throwOnAccept = false
        crypto.createReceiptBytes = null
        assertEquals(
            F10InboundDataResult.NoAckReceiptCreationFailed,
            receiver.handleInboundData(makeInbound(F10PacketKind.DATA, a, c, m1, attemptId(6), createdAt, expiresAt)),
        )
        crypto.createReceiptBytes = byteArrayOf(1, 2, 3)

        // Sender rejects wrong sender, unverified receipt, and stale/expired ACK without closing active send.
        sender.registerSend(key, createdAt, expiresAt)
        val round = sender.pollDueRounds().single()
        sender.onFrameWriteCompleted(key, round.attemptId)

        assertEquals(
            F10InboundAckResult.RejectedWrongSender,
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, e, a, m1, attemptId(10), createdAt, expiresAt)),
        )
        crypto.verifyReceiptResult = false
        assertEquals(
            F10InboundAckResult.RejectedUnverified,
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(11), createdAt, expiresAt)),
        )
        crypto.verifyReceiptResult = true

        // Expired ACK packet arriving before send deadline is ignored without expiring the send itself.
        clock.advanceSeconds(10L)
        assertEquals(
            F10InboundAckResult.IgnoredLate,
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(12), createdAt, createdAt + 5L)),
        )
        assertEquals(F10DeliveryState.AWAITING_ACK, sender.getSend(key)!!.state)

        // Late ACK after send deadline settles UNCONFIRMED and ignores receipt.
        clock.advanceSeconds(90L)
        assertEquals(
            F10InboundAckResult.IgnoredLate,
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(13), createdAt, expiresAt)),
        )
        assertEquals(F10DeliveryState.UNCONFIRMED, sender.getSend(key)!!.state)
        assertTrue(events.diagnostics.any { it is F10DiagnosticEvent.WrongSenderAckRejected })
        assertTrue(events.diagnostics.any { it is F10DiagnosticEvent.UnverifiedAckRejected })
        assertTrue(events.diagnostics.any { it is F10DiagnosticEvent.LateAckIgnored })
    }

    @Test
    fun retryScheduleIs15s30s60sThenListenOnlyUntilExpiryWithFanOutCountedOnce() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val b = nodeId("B")
        val d = nodeId("D")
        val c = nodeId("C")
        val m1 = messageId("SCHED")
        val key = F10SendKey(a, c, m1)
        val events = RecordingEvents()
        val feedback = RecordingFeedback()

        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            routeFeedback = feedback,
            eventListener = events,
        )
        val createdAt = clock.currentEpochSeconds()
        val expiresAt = createdAt + 300L
        sender.registerSend(key, createdAt, expiresAt)

        // Round 1: fan-out writes to B and D count as ONE attempt; relay enqueue is diagnostic only.
        val r1 = sender.pollDueRounds().single()
        sender.onRelayEnqueuedDiagnostic(key, r1.attemptId)
        assertEquals(0, sender.getSend(key)!!.attemptCount)
        assertEquals(F10DeliveryState.QUEUED, sender.getSend(key)!!.state)

        sender.onFrameWriteCompleted(key, r1.attemptId, targetNeighbourId = b)
        sender.onFrameWriteCompleted(key, r1.attemptId, targetNeighbourId = d)
        assertEquals(1, sender.getSend(key)!!.attemptCount)
        assertEquals(F10DeliveryState.AWAITING_ACK, sender.getSend(key)!!.state)

        // Not due until +15s.
        clock.advanceMillis(14_999L)
        assertTrue(sender.pollDueRounds().isEmpty())
        clock.advanceMillis(1L)
        val r2 = sender.pollDueRounds().single()
        assertEquals(2, r2.roundNumber)
        // Fan-out round passes null failedNextHop on timeout.
        assertEquals(listOf(Triple<F10NodeId, F10MessageId, F10NodeId?>(c, m1, null)), feedback.timeouts)
        sender.onFrameWriteCompleted(key, r2.attemptId, targetNeighbourId = b)
        // Stale completion from round 1 must not count or reset timer.
        sender.onFrameWriteCompleted(key, r1.attemptId, targetNeighbourId = b)
        assertEquals(2, sender.getSend(key)!!.attemptCount)

        // Not due until +30s.
        clock.advanceMillis(29_999L)
        assertTrue(sender.pollDueRounds().isEmpty())
        clock.advanceMillis(1L)
        val r3 = sender.pollDueRounds().single()
        assertEquals(3, r3.roundNumber)
        assertEquals(b, feedback.timeouts.last().third)
        sender.onFrameWriteCompleted(key, r3.attemptId, targetNeighbourId = b)
        assertEquals(3, sender.getSend(key)!!.attemptCount)

        // Not due until +60s.
        clock.advanceMillis(59_999L)
        assertTrue(sender.pollDueRounds().isEmpty())
        clock.advanceMillis(1L)
        val r4 = sender.pollDueRounds().single()
        assertEquals(4, r4.roundNumber)
        sender.onFrameWriteCompleted(key, r4.attemptId, targetNeighbourId = b)
        assertEquals(4, sender.getSend(key)!!.attemptCount)
        assertTrue(sender.getSend(key)!!.listenOnly)

        // After 4 sends, no further retries occur; still listens until expiry.
        clock.advanceSeconds(120L)
        assertTrue(sender.pollDueRounds().isEmpty())
        assertEquals(F10DeliveryState.AWAITING_ACK, sender.getSend(key)!!.state)

        // Verified ACK arriving during listen-only window before deadline still confirms delivery.
        assertEquals(
            F10InboundAckResult.Confirmed(key, attemptCount = 4),
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(99), createdAt, expiresAt)),
        )
        assertEquals(F10DeliveryState.DELIVERED, sender.getSend(key)!!.state)
    }

    @Test
    fun pausesWhileIsolatedResumesOnReconnectAndPreservesDeadlinesAndTerminalOutcomes() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val m1 = messageId("ISO1")
        val m2 = messageId("ISO2")
        val k1 = F10SendKey(a, c, m1)
        val k2 = F10SendKey(a, c, m2)
        val outbox = RecordingOutboxHook()

        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            outboxHook = outbox,
        )
        val createdAt = clock.currentEpochSeconds()
        sender.registerSend(k1, createdAt, createdAt + 100L)
        sender.registerSend(k2, createdAt, createdAt + 20L)

        // Start round for k1, then go isolated before write completes -> released without burning attempt.
        val r1 = sender.pollDueRounds().first { it.key == k1 }
        sender.setIsolated(true)
        assertTrue(sender.isIsolated)
        assertEquals(0, sender.getSend(k1)!!.attemptCount)
        assertTrue(k1 in outbox.released)
        assertTrue(sender.pollDueRounds().isEmpty())

        // While isolated, k2 hits deadline with zero writes -> EXPIRED.
        clock.advanceSeconds(20L)
        assertEquals(1, sender.sweepExpired())
        assertEquals(F10DeliveryState.EXPIRED, sender.getSend(k2)!!.state)
        assertEquals(F10CancelResult.AlreadyTerminal(F10DeliveryState.EXPIRED), sender.cancelSend(k2))

        // On reconnect, k1 resumes with original deadline and attemptCount == 0.
        val resumed = sender.onReconnected()
        assertFalse(sender.isIsolated)
        assertEquals(listOf(k1), resumed.map { it.key })
        assertNotEquals(r1.attemptId, resumed.single().attemptId)
        assertEquals(createdAt + 100L, resumed.single().expiresAtEpochSeconds)

        // Cancel k1 and confirm terminal state cannot be overwritten.
        assertEquals(F10CancelResult.Cancelled, sender.cancelSend(k1))
        assertEquals(F10DeliveryState.CANCELLED, sender.getSend(k1)!!.state)
        assertEquals(
            F10InboundAckResult.IgnoredAlreadyTerminal(F10DeliveryState.CANCELLED),
            sender.handleInboundAck(makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(50), createdAt, createdAt + 100L)),
        )
    }

    @Test
    fun copiesPayloadsDefensivelyAndEnforcesAttemptIdUniqueness() {
        val rawNode = ByteArray(16) { it.toByte() }
        val rawMsg = ByteArray(16) { (it + 10).toByte() }
        val rawAttempt = ByteArray(16) { (it + 20).toByte() }
        val n = F10NodeId(rawNode)
        val m = F10MessageId(rawMsg)
        val att = F10AttemptId(rawAttempt)
        rawNode[0] = 0x7F
        rawMsg[0] = 0x7F
        rawAttempt[0] = 0x7F
        assertEquals(0.toByte(), n.toByteArray()[0])
        assertEquals(10.toByte(), m.toByteArray()[0])
        assertEquals(20.toByte(), att.toByteArray()[0])

        val payload = byteArrayOf(5, 6, 7)
        val packet = makeInbound(F10PacketKind.DATA, n, nodeId("DST"), m, att, 100L, 200L, payload = payload)
        payload[0] = 99
        val copy = packet.protectedPayload()
        copy[1] = 88
        assertContentEquals(byteArrayOf(5, 6, 7), packet.protectedPayload())

        // Duplicate attemptId from generator fails loudly without partial mutation or spurious timeout.
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val dupGen = F10AttemptIdGenerator { attemptId(7) }
        val sender = DeliveryReceiptCoordinator(a, clock, dupGen, FakeDeliverySink(), FakeReceiptCrypto())
        val key = F10SendKey(a, c, messageId("DUP"))
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(key, nowSec, nowSec + 100L)
        val round = sender.pollDueRounds().single()
        sender.onFrameWriteCompleted(key, round.attemptId)
        clock.advanceSeconds(15L)
        assertFailsWith<IllegalStateException> { sender.pollDueRounds() }
    }

    @Test
    fun routeFeedbackSeesAwaitingAckTrueDuringVerifiedAckCallbackThenFalse() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val b = nodeId("B")
        val c = nodeId("C")
        val m1 = messageId("FB1")
        val key = F10SendKey(a, c, m1)
        var awaitingDuringCallback: Boolean? = null
        val events = RecordingEvents()
        lateinit var sender: DeliveryReceiptCoordinator
        sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            routeFeedback = object : F10RouteFeedback {
                override fun onVerifiedMatchingAck(senderId: F10NodeId, messageId: F10MessageId, incomingNeighbourId: F10NodeId?) {
                    awaitingDuringCallback = sender.isAwaitingAck(senderId, messageId)
                }
            },
            eventListener = events,
        )
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(key, nowSec, nowSec + 100L)
        val round = sender.pollDueRounds().single()
        sender.onFrameWriteCompleted(key, round.attemptId, targetNeighbourId = b)

        val ack = makeInbound(F10PacketKind.ACK, c, a, m1, attemptId(90), nowSec, nowSec + 100L, incomingNeighbour = b)
        assertEquals(F10InboundAckResult.Confirmed(key, 1), sender.handleInboundAck(ack))
        assertEquals(true, awaitingDuringCallback)
        assertFalse(sender.isAwaitingAck(c, m1))
        assertEquals(1, events.delivery.count { it.state == F10DeliveryState.DELIVERED })
    }

    @Test
    fun pollDueRoundsIsAtomicWhenSecondSendAttemptAllocationFails() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val b = nodeId("B")
        val c = nodeId("C")
        val k1 = F10SendKey(a, c, messageId("AT1"))
        val k2 = F10SendKey(a, c, messageId("AT2"))
        val feedback = RecordingFeedback()

        var genCalls = 0
        val seq = listOf(attemptId(1), attemptId(2), attemptId(3))
        val generator = F10AttemptIdGenerator {
            val idx = genCalls++
            if (idx < seq.size) seq[idx] else attemptId(2) // Always collides with k2's round-1 attemptId.
        }
        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = generator,
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            routeFeedback = feedback,
        )
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(k1, nowSec, nowSec + 100L)
        sender.registerSend(k2, nowSec, nowSec + 100L)

        val r1 = sender.pollDueRounds()
        assertEquals(2, r1.size)
        for (round in r1) {
            sender.onFrameWriteCompleted(round.key, round.attemptId, targetNeighbourId = b)
        }

        clock.advanceSeconds(15L)
        assertFailsWith<IllegalStateException> { sender.pollDueRounds() }
        // Neither send emitted a timeout callback, and k1's stale round-1 attempt remains intact (not overwritten).
        assertTrue(feedback.timeouts.isEmpty())
        assertEquals(1, sender.getSend(k1)!!.attemptCount)
        assertEquals(1, sender.getSend(k2)!!.attemptCount)
    }

    @Test
    fun inboundAckAttemptIdCollisionRegeneratesOrReturnsNoAckWithoutCrashing() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val m1 = messageId("COL1")
        val dataAttempt = attemptId(50)
        val nowSec = clock.currentEpochSeconds()
        val data = makeInbound(F10PacketKind.DATA, a, c, m1, dataAttempt, nowSec, nowSec + 60L)

        // First call collides with DATA attemptId; second call succeeds.
        var calls = 0
        val recoveringReceiver = DeliveryReceiptCoordinator(
            localNodeId = c,
            clock = clock,
            attemptIdGenerator = F10AttemptIdGenerator {
                if (calls++ == 0) dataAttempt else attemptId(51)
            },
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
        )
        val ackRes = assertIs<F10InboundDataResult.AckReady>(recoveringReceiver.handleInboundData(data))
        assertEquals(attemptId(51), ackRes.ack.attemptId)
        assertEquals(2, calls)

        // Repeated collisions exhaust retry budget and return NoAckReceiptCreationFailed without throwing.
        val stuckReceiver = DeliveryReceiptCoordinator(
            localNodeId = c,
            clock = clock,
            attemptIdGenerator = F10AttemptIdGenerator { dataAttempt },
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
        )
        assertEquals(
            F10InboundDataResult.NoAckReceiptCreationFailed,
            stuckReceiver.handleInboundData(data),
        )
    }

    @Test
    fun firstWriteAtDeadlineRecordsAttemptBeforeUnconfirmedTerminal() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val key = F10SendKey(a, c, messageId("EDGE"))
        val callOrder = mutableListOf<String>()
        val outbox = object : F10OutboxHook {
            override fun onAttemptRecorded(key: F10SendKey, attemptCount: Int, nextRetryAtEpochMillis: Long) {
                callOrder.add("attempt:$attemptCount")
            }
            override fun onTerminal(key: F10SendKey, state: F10DeliveryState, attemptCount: Int, terminatedAtEpochMillis: Long) {
                callOrder.add("terminal:$state:$attemptCount")
            }
        }
        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            outboxHook = outbox,
        )
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(key, nowSec, nowSec + 10L)
        val round = sender.pollDueRounds().single()
        clock.advanceSeconds(10L)
        sender.onFrameWriteCompleted(key, round.attemptId)

        assertEquals(F10DeliveryState.UNCONFIRMED, sender.getSend(key)!!.state)
        assertEquals(1, sender.getSend(key)!!.attemptCount)
        assertEquals(listOf("attempt:1", "terminal:UNCONFIRMED:1"), callOrder)
    }

    @Test
    fun callbacksCanRegisterNewSendsDuringIsolationAndExpirySweep() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val k1 = F10SendKey(a, c, messageId("REENT1"))
        val k2 = F10SendKey(a, c, messageId("REENT2"))
        val k3 = F10SendKey(a, c, messageId("REENT3"))
        val k4 = F10SendKey(a, c, messageId("REENT4"))
        var registeredDuringRelease = false
        var registeredDuringTerminal = false

        lateinit var sender: DeliveryReceiptCoordinator
        sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            outboxHook = object : F10OutboxHook {
                override fun onRoundReleased(key: F10SendKey) {
                    if (!registeredDuringRelease) {
                        registeredDuringRelease = true
                        val nowSec = clock.currentEpochSeconds()
                        assertEquals(F10RegisterResult.REGISTERED, sender.registerSend(k3, nowSec, nowSec + 100L))
                    }
                }
                override fun onTerminal(key: F10SendKey, state: F10DeliveryState, attemptCount: Int, terminatedAtEpochMillis: Long) {
                    if (!registeredDuringTerminal) {
                        registeredDuringTerminal = true
                        val nowSec = clock.currentEpochSeconds()
                        assertEquals(F10RegisterResult.REGISTERED, sender.registerSend(k4, nowSec, nowSec + 100L))
                    }
                }
            },
        )
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(k1, nowSec, nowSec + 10L)
        sender.registerSend(k2, nowSec, nowSec + 50L)
        sender.pollDueRounds()

        sender.setIsolated(true)
        assertTrue(registeredDuringRelease)
        assertEquals(F10DeliveryState.QUEUED, sender.getSend(k3)!!.state)

        clock.advanceSeconds(10L)
        assertEquals(1, sender.sweepExpired())
        assertTrue(registeredDuringTerminal)
        assertEquals(F10DeliveryState.EXPIRED, sender.getSend(k1)!!.state)
        assertEquals(F10DeliveryState.QUEUED, sender.getSend(k4)!!.state)
    }

    @Test
    fun sameNeighbourDualWritesPreserveFailedNextHopWhileDistinctNeighboursClearIt() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val b = nodeId("B")
        val d = nodeId("D")
        val c = nodeId("C")
        val kSame = F10SendKey(a, c, messageId("SAME"))
        val kDiff = F10SendKey(a, c, messageId("DIFF"))
        val feedback = RecordingFeedback()

        val sender = DeliveryReceiptCoordinator(
            localNodeId = a,
            clock = clock,
            attemptIdGenerator = seqAttemptGenerator(),
            deliverySink = FakeDeliverySink(),
            receiptCrypto = FakeReceiptCrypto(),
            routeFeedback = feedback,
        )
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(kSame, nowSec, nowSec + 100L)
        sender.registerSend(kDiff, nowSec, nowSec + 100L)

        val rounds = sender.pollDueRounds().associateBy { it.key }
        val rSame = rounds.getValue(kSame)
        val rDiff = rounds.getValue(kDiff)
        sender.onFrameWriteCompleted(kSame, rSame.attemptId, targetNeighbourId = b)
        sender.onFrameWriteCompleted(kSame, rSame.attemptId, targetNeighbourId = b)
        sender.onFrameWriteCompleted(kDiff, rDiff.attemptId, targetNeighbourId = b)
        sender.onFrameWriteCompleted(kDiff, rDiff.attemptId, targetNeighbourId = d)

        clock.advanceSeconds(15L)
        sender.pollDueRounds()
        val byMessage = feedback.timeouts.associate { it.second to it.third }
        assertEquals(b, byMessage[kSame.messageId])
        assertEquals(null, byMessage[kDiff.messageId])
    }

    @Test
    fun isAwaitingAckReturnsFalseOnceExpiredWithoutMutatingState() {
        val clock = FakeF10Clock()
        val a = nodeId("A")
        val c = nodeId("C")
        val m1 = messageId("EXPQ")
        val key = F10SendKey(a, c, m1)
        val sender = DeliveryReceiptCoordinator(a, clock, seqAttemptGenerator(), FakeDeliverySink(), FakeReceiptCrypto())
        val nowSec = clock.currentEpochSeconds()
        sender.registerSend(key, nowSec, nowSec + 10L)

        assertTrue(sender.isAwaitingAck(c, m1))
        clock.advanceMillis(9_999L)
        assertTrue(sender.isAwaitingAck(c, m1))
        clock.advanceMillis(1L)
        assertFalse(sender.isAwaitingAck(c, m1))
        // Query must not mutate tracked state before sweep.
        assertEquals(F10DeliveryState.QUEUED, sender.getSend(key)!!.state)
    }
}
