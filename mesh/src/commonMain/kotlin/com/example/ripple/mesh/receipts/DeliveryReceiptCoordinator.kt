package com.example.ripple.mesh.receipts

/**
 * Synchronous, deterministic coordinator for F10 (Delivery Receipts and Retransmission).
 *
 * Implements:
 * - Verified inbound DATA -> [F10DeliverySink] using `(sourceId, messageId)` ->
 *   reversed protected ACK capped at DATA deadline on `ACCEPTED`/`ALREADY_ACCEPTED`.
 * - Zero ACK generation for ACK packets, rejected/failed storage, or unverified/expired DATA.
 * - Origin ACK validation (intended sender, active matching message, unexpired, verified).
 * - Retry schedule: 15s, 30s, 60s with fresh attempt IDs, 4 total sends, then listen-only
 *   until expiry.
 * - Attempt counting on first complete frame write per round regardless of fan-out.
 * - Isolation pause and reconnect resume without resetting deadlines or attempt counts.
 * - Terminal outcome preservation and diagnostic-only link-write/relay-enqueue events.
 *
 * Not thread-safe; callers serialize access on the mesh event loop / single scheduler.
 */
class DeliveryReceiptCoordinator(
    private val localNodeId: F10NodeId,
    private val clock: F10Clock,
    private val attemptIdGenerator: F10AttemptIdGenerator,
    private val deliverySink: F10DeliverySink,
    private val receiptCrypto: F10ReceiptCrypto,
    private val routeFeedback: F10RouteFeedback = F10RouteFeedback.NO_OP,
    private val outboxHook: F10OutboxHook = F10OutboxHook.NO_OP,
    private val eventListener: F10EventListener = F10EventListener.NO_OP,
    private val policy: F10Policy = F10Policy(),
) {
    private class ActiveRound(
        val attemptId: F10AttemptId,
        var firstWriteRecorded: Boolean = false,
        var hasAnyWrite: Boolean = false,
        var singleWrittenNeighbour: F10NodeId? = null,
        var wroteMultipleNeighbours: Boolean = false,
    ) {
        val failedNextHopOrNull: F10NodeId?
            get() = if (hasAnyWrite && !wroteMultipleNeighbours) singleWrittenNeighbour else null

        fun recordTarget(targetNeighbourId: F10NodeId?) {
            if (!hasAnyWrite) {
                hasAnyWrite = true
                singleWrittenNeighbour = targetNeighbourId
            } else if (singleWrittenNeighbour != targetNeighbourId) {
                singleWrittenNeighbour = null
                wroteMultipleNeighbours = true
            }
        }
    }

    private class TrackedSend(
        val key: F10SendKey,
        val createdAtEpochSeconds: Long,
        val expiresAtEpochSeconds: Long,
        val expiresAtMonotonicMillis: Long,
        var state: F10DeliveryState = F10DeliveryState.QUEUED,
        var attemptCount: Int = 0,
        var nextRetryAtMonotonicMillis: Long,
        var listenOnly: Boolean = false,
        var activeRound: ActiveRound? = null,
        val usedAttemptIds: MutableSet<F10AttemptId> = LinkedHashSet(),
    ) {
        fun snapshot(): F10SendSnapshot = F10SendSnapshot(
            key = key,
            state = state,
            attemptCount = attemptCount,
            expiresAtEpochSeconds = expiresAtEpochSeconds,
            listenOnly = listenOnly,
        )
    }

    private val sends = LinkedHashMap<F10SendKey, TrackedSend>()
    private var isolated: Boolean = false

    val isIsolated: Boolean
        get() = isolated

    /** Registers a local outbound send for delivery tracking and retry scheduling. */
    fun registerSend(
        key: F10SendKey,
        createdAtEpochSeconds: Long,
        expiresAtEpochSeconds: Long,
    ): F10RegisterResult {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()

        if (key.sourceId != localNodeId) {
            return F10RegisterResult.REJECTED_NOT_ORIGIN
        }
        if (!isValidLifetime(createdAtEpochSeconds, expiresAtEpochSeconds)) {
            return F10RegisterResult.REJECTED_INVALID_LIFETIME
        }
        val remainingMillis = remainingPacketLifetimeMillis(expiresAtEpochSeconds, nowEpoch)
        if (remainingMillis <= 0L) {
            return F10RegisterResult.REJECTED_EXPIRED
        }
        if (key in sends) {
            return F10RegisterResult.REJECTED_DUPLICATE
        }

        val tracked = TrackedSend(
            key = key,
            createdAtEpochSeconds = createdAtEpochSeconds,
            expiresAtEpochSeconds = expiresAtEpochSeconds,
            expiresAtMonotonicMillis = safeAddMillis(nowMonotonic, remainingMillis),
            nextRetryAtMonotonicMillis = nowMonotonic,
        )
        sends[key] = tracked
        eventListener.onDeliveryEvent(
            F10DeliveryEvent(key, F10DeliveryState.QUEUED, attemptCount = 0, atEpochMillis = nowEpoch),
        )
        return F10RegisterResult.REGISTERED
    }

    /**
     * Returns `true` only when `(localNodeId, destinationId, messageId)` is active,
     * unexpired, and awaiting confirmation. Never mutates send state.
     */
    fun isAwaitingAck(destinationId: F10NodeId, messageId: F10MessageId): Boolean {
        val send = sends[F10SendKey(localNodeId, destinationId, messageId)] ?: return false
        if (send.state.isTerminal) return false
        return clock.monotonicMillis() < send.expiresAtMonotonicMillis &&
            !isExpired(send.expiresAtEpochSeconds, clock.epochMillis())
    }

    fun getSend(key: F10SendKey): F10SendSnapshot? = sends[key]?.snapshot()

    /** Pauses outbound dispatching while isolated and releases any unstarted rounds without counting attempts. */
    fun setIsolated(isolated: Boolean) {
        this.isolated = isolated
        if (isolated) {
            val releasedKeys = mutableListOf<F10SendKey>()
            for (send in sends.values) {
                if (send.state.isTerminal) continue
                val round = send.activeRound ?: continue
                if (!round.firstWriteRecorded) {
                    send.activeRound = null
                    releasedKeys.add(send.key)
                }
            }
            for (key in releasedKeys) {
                outboxHook.onRoundReleased(key)
            }
        }
    }

    /** Clears isolation and returns all immediately eligible retry rounds. */
    fun onReconnected(): List<F10DispatchRound> {
        isolated = false
        return pollDueRounds()
    }

    /**
     * Sweeps expired sends, then atomically allocates fresh attempt IDs for all due rounds.
     *
     * Respects isolation pause, preserves deadlines/attempt counts across reconnects,
     * stops scheduling after 4 completed sends (listen-only until expiry), and leaves
     * all sends untouched (with zero timeout callbacks) if attempt-ID allocation fails.
     */
    fun pollDueRounds(): List<F10DispatchRound> {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()
        sweepExpiredAt(nowMonotonic, nowEpoch)
        if (isolated) return emptyList()

        data class StagedRound(
            val send: TrackedSend,
            val attemptId: F10AttemptId,
            val roundNumber: Int,
            val notifyTimeout: Boolean,
            val failedNextHop: F10NodeId?,
        )

        val staged = mutableListOf<StagedRound>()
        val batchAttemptIds = HashSet<F10AttemptId>()
        for (send in sends.values) {
            if (send.state.isTerminal || send.listenOnly) continue
            if (send.attemptCount >= policy.maxAttempts) {
                send.listenOnly = true
                send.nextRetryAtMonotonicMillis = Long.MAX_VALUE
                continue
            }

            val currentRound = send.activeRound
            val readyForInitialSend = currentRound == null &&
                nowMonotonic >= send.nextRetryAtMonotonicMillis
            val readyForRetry = currentRound != null &&
                currentRound.firstWriteRecorded &&
                nowMonotonic >= send.nextRetryAtMonotonicMillis

            if (!readyForInitialSend && !readyForRetry) continue

            val excludedIds = HashSet<F10AttemptId>(send.usedAttemptIds.size + batchAttemptIds.size)
            excludedIds.addAll(send.usedAttemptIds)
            excludedIds.addAll(batchAttemptIds)
            val freshAttemptId = tryGenerateDistinctAttemptId(excludedIds)
                ?: throw IllegalStateException("Unable to allocate unique attemptId")
            batchAttemptIds.add(freshAttemptId)

            staged.add(
                StagedRound(
                    send = send,
                    attemptId = freshAttemptId,
                    roundNumber = send.attemptCount + 1,
                    notifyTimeout = readyForRetry,
                    failedNextHop = if (readyForRetry) currentRound.failedNextHopOrNull else null,
                ),
            )
        }

        val rounds = ArrayList<F10DispatchRound>(staged.size)
        for (item in staged) {
            item.send.usedAttemptIds.add(item.attemptId)
            item.send.activeRound = ActiveRound(item.attemptId)
            rounds.add(
                F10DispatchRound(
                    key = item.send.key,
                    attemptId = item.attemptId,
                    roundNumber = item.roundNumber,
                    expiresAtEpochSeconds = item.send.expiresAtEpochSeconds,
                ),
            )
        }

        for (item in staged) {
            if (item.notifyTimeout) {
                routeFeedback.onReceiptTimeout(
                    destinationId = item.send.key.destinationId,
                    messageId = item.send.key.messageId,
                    failedNextHop = item.failedNextHop,
                )
            }
        }
        return rounds
    }

    /**
     * Records completion of an outbound frame write for [attemptId].
     *
     * Only the **first** complete frame write in the active round increments `attemptCount`,
     * transitions `QUEUED -> AWAITING_ACK`, and schedules the next retry (15s/30s/60s or
     * listen-only after round 4). Subsequent fan-out writes and stale rounds emit diagnostics only.
     */
    fun onFrameWriteCompleted(
        key: F10SendKey,
        attemptId: F10AttemptId,
        targetNeighbourId: F10NodeId? = null,
    ) {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()
        eventListener.onDiagnosticEvent(F10DiagnosticEvent.LinkWriteCompleted(key, attemptId))

        val send = sends[key] ?: return
        if (send.state.isTerminal) return
        val round = send.activeRound ?: return
        if (round.attemptId != attemptId) return

        round.recordTarget(targetNeighbourId)

        val expired = nowMonotonic >= send.expiresAtMonotonicMillis ||
            isExpired(send.expiresAtEpochSeconds, nowEpoch)

        if (!round.firstWriteRecorded) {
            round.firstWriteRecorded = true
            send.attemptCount++
            if (expired) {
                outboxHook.onAttemptRecorded(
                    key = key,
                    attemptCount = send.attemptCount,
                    nextRetryAtEpochMillis = safeEpochMillis(send.expiresAtEpochSeconds),
                )
                settleTerminal(send, F10DeliveryState.UNCONFIRMED, nowEpoch)
                return
            }

            if (send.state == F10DeliveryState.QUEUED) {
                send.state = F10DeliveryState.AWAITING_ACK
                eventListener.onDeliveryEvent(
                    F10DeliveryEvent(key, F10DeliveryState.AWAITING_ACK, send.attemptCount, nowEpoch),
                )
            }

            val nextDelayIndex = send.attemptCount - 1
            if (send.attemptCount >= policy.maxAttempts) {
                send.listenOnly = true
                send.nextRetryAtMonotonicMillis = Long.MAX_VALUE
                outboxHook.onAttemptRecorded(
                    key = key,
                    attemptCount = send.attemptCount,
                    nextRetryAtEpochMillis = safeEpochMillis(send.expiresAtEpochSeconds),
                )
            } else {
                val delayMillis = policy.retryDelaysMillis[nextDelayIndex]
                send.nextRetryAtMonotonicMillis = safeAddMillis(nowMonotonic, delayMillis)
                outboxHook.onAttemptRecorded(
                    key = key,
                    attemptCount = send.attemptCount,
                    nextRetryAtEpochMillis = safeAddMillis(nowEpoch, delayMillis),
                )
            }
        } else if (expired) {
            settleTerminal(send, F10DeliveryState.UNCONFIRMED, nowEpoch)
        }
    }

    /** Releases an active round that completed with zero written frames without counting an attempt. */
    fun onRoundFinishedWithoutWrite(key: F10SendKey, attemptId: F10AttemptId) {
        val send = sends[key] ?: return
        if (send.state.isTerminal) return
        val round = send.activeRound ?: return
        if (round.attemptId != attemptId || round.firstWriteRecorded) return
        send.activeRound = null
        outboxHook.onRoundReleased(key)
    }

    /** Records relay enqueue as diagnostic telemetry only (never affects delivery state). */
    fun onRelayEnqueuedDiagnostic(key: F10SendKey, attemptId: F10AttemptId) {
        eventListener.onDiagnosticEvent(F10DiagnosticEvent.RelayEnqueued(key, attemptId))
    }

    /** Cancels a pending local send without overwriting an already-terminal outcome. */
    fun cancelSend(key: F10SendKey): F10CancelResult {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()
        val send = sends[key] ?: return F10CancelResult.NotFound
        if (send.state.isTerminal) {
            return F10CancelResult.AlreadyTerminal(send.state)
        }
        if (nowMonotonic >= send.expiresAtMonotonicMillis || isExpired(send.expiresAtEpochSeconds, nowEpoch)) {
            val expiredState = terminalStateForDeadline(send.attemptCount)
            settleTerminal(send, expiredState, nowEpoch)
            return F10CancelResult.AlreadyTerminal(expiredState)
        }
        settleTerminal(send, F10DeliveryState.CANCELLED, nowEpoch)
        return F10CancelResult.Cancelled
    }

    /** Expires any active send whose deadline has passed (`EXPIRED` if 0 writes, else `UNCONFIRMED`). */
    fun sweepExpired(): Int = sweepExpiredAt(clock.monotonicMillis(), clock.epochMillis())

    /**
     * Handles an inbound DATA packet addressed to this node:
     * never ACKs an ACK, verifies envelope and expiry, submits `(sourceId, messageId)`
     * to [deliverySink], and creates a reversed protected ACK capped at DATA expiry on
     * `ACCEPTED` or `ALREADY_ACCEPTED`.
     */
    fun handleInboundData(packet: F10InboundPacket): F10InboundDataResult {
        val nowEpoch = clock.epochMillis()
        if (packet.kind == F10PacketKind.ACK) {
            return F10InboundDataResult.IgnoredAckPacket
        }
        if (packet.destinationId != localNodeId) {
            return F10InboundDataResult.IgnoredNotForLocal
        }
        if (packet.hopsLeft < 0 || packet.hopsLeft >= policy.maxHops) {
            return F10InboundDataResult.RejectedInvalidHops
        }
        if (isExpired(packet.expiresAtEpochSeconds, nowEpoch)) {
            return F10InboundDataResult.RejectedExpired
        }
        val envelopeVerified = try {
            receiptCrypto.verifyEnvelope(packet)
        } catch (_: Throwable) {
            false
        }
        if (!envelopeVerified) {
            return F10InboundDataResult.RejectedUnverified
        }

        val sinkOutcome = try {
            deliverySink.accept(
                key = F10DeliveryKey(packet.sourceId, packet.messageId),
                protectedPayload = packet.protectedPayload(),
                expiresAtEpochSeconds = packet.expiresAtEpochSeconds,
            )
        } catch (_: Throwable) {
            F10SinkOutcome.STORAGE_FAILED
        }

        val duplicate = when (sinkOutcome) {
            F10SinkOutcome.ACCEPTED -> false
            F10SinkOutcome.ALREADY_ACCEPTED -> true
            F10SinkOutcome.REJECTED -> return F10InboundDataResult.NoAckRejected
            F10SinkOutcome.STORAGE_FAILED -> return F10InboundDataResult.NoAckStorageFailed
        }

        val nowEpochSeconds = floorSeconds(nowEpoch)
        val ackExpiresAt = minOf(
            packet.expiresAtEpochSeconds,
            safeAddSeconds(nowEpochSeconds, policy.maxLifetimeSeconds),
        )
        if (isExpired(ackExpiresAt, nowEpoch)) {
            return F10InboundDataResult.RejectedExpired
        }

        val ackAttemptId = tryGenerateDistinctAttemptId(setOf(packet.attemptId))
            ?: return F10InboundDataResult.NoAckReceiptCreationFailed

        val receiptBytes = try {
            receiptCrypto.createProtectedReceipt(
                ackSourceId = packet.destinationId,
                ackDestinationId = packet.sourceId,
                messageId = packet.messageId,
                createdAtEpochSeconds = nowEpochSeconds,
                expiresAtEpochSeconds = ackExpiresAt,
            )
        } catch (_: Throwable) {
            null
        } ?: return F10InboundDataResult.NoAckReceiptCreationFailed

        if (receiptBytes.isEmpty()) {
            return F10InboundDataResult.NoAckReceiptCreationFailed
        }

        val ack = F10OutboundAck(
            sourceId = packet.destinationId,
            destinationId = packet.sourceId,
            messageId = packet.messageId,
            attemptId = ackAttemptId,
            createdAtEpochSeconds = nowEpochSeconds,
            expiresAtEpochSeconds = ackExpiresAt,
            hopsLeft = policy.maxHops,
            protectedPayload = receiptBytes,
        )
        return F10InboundDataResult.AckReady(ack, duplicateDelivery = duplicate)
    }

    /**
     * Handles an inbound ACK packet at the original sender:
     * accepts only a verified receipt from the intended recipient for an active,
     * unexpired matching message; ignores duplicate, stale, wrong-sender, and late ACKs.
     */
    fun handleInboundAck(packet: F10InboundPacket): F10InboundAckResult {
        val nowMonotonic = clock.monotonicMillis()
        val nowEpoch = clock.epochMillis()
        if (packet.kind != F10PacketKind.ACK) {
            return F10InboundAckResult.IgnoredNotAck
        }
        if (packet.destinationId != localNodeId) {
            return F10InboundAckResult.IgnoredNotForLocal
        }
        if (packet.hopsLeft < 0 || packet.hopsLeft >= policy.maxHops) {
            return F10InboundAckResult.RejectedInvalidHops
        }

        val exactKey = F10SendKey(
            sourceId = localNodeId,
            destinationId = packet.sourceId,
            messageId = packet.messageId,
        )
        val send = sends[exactKey]
        if (send == null) {
            val matchesDifferentRecipient = sends.values.any {
                it.key.sourceId == localNodeId &&
                    it.key.messageId == packet.messageId &&
                    it.key.destinationId != packet.sourceId
            }
            return if (matchesDifferentRecipient) {
                eventListener.onDiagnosticEvent(F10DiagnosticEvent.WrongSenderAckRejected(packet.messageId))
                F10InboundAckResult.RejectedWrongSender
            } else {
                F10InboundAckResult.IgnoredUnknownMessage
            }
        }

        if (send.state.isTerminal) {
            eventListener.onDiagnosticEvent(F10DiagnosticEvent.DuplicateAckIgnored(packet.messageId))
            return F10InboundAckResult.IgnoredAlreadyTerminal(send.state)
        }

        if (nowMonotonic >= send.expiresAtMonotonicMillis || isExpired(send.expiresAtEpochSeconds, nowEpoch)) {
            settleTerminal(send, terminalStateForDeadline(send.attemptCount), nowEpoch)
            eventListener.onDiagnosticEvent(F10DiagnosticEvent.LateAckIgnored(packet.messageId))
            return F10InboundAckResult.IgnoredLate
        }
        if (isExpired(packet.expiresAtEpochSeconds, nowEpoch)) {
            eventListener.onDiagnosticEvent(F10DiagnosticEvent.LateAckIgnored(packet.messageId))
            return F10InboundAckResult.IgnoredLate
        }

        val verified = try {
            receiptCrypto.verifyReceipt(
                packet = packet,
                expectedSender = send.key.destinationId,
                expectedReceiver = send.key.sourceId,
                expectedMessageId = send.key.messageId,
            )
        } catch (_: Throwable) {
            false
        }
        if (!verified) {
            eventListener.onDiagnosticEvent(F10DiagnosticEvent.UnverifiedAckRejected(packet.messageId))
            return F10InboundAckResult.RejectedUnverified
        }

        try {
            routeFeedback.onVerifiedMatchingAck(
                senderId = packet.sourceId,
                messageId = packet.messageId,
                incomingNeighbourId = packet.incomingNeighbourId,
            )
        } finally {
            settleTerminal(send, F10DeliveryState.DELIVERED, nowEpoch)
        }
        return F10InboundAckResult.Confirmed(send.key, send.attemptCount)
    }

    private fun sweepExpiredAt(nowMonotonic: Long, nowEpoch: Long): Int {
        val expiredSends = sends.values.filter { send ->
            !send.state.isTerminal &&
                (nowMonotonic >= send.expiresAtMonotonicMillis || isExpired(send.expiresAtEpochSeconds, nowEpoch))
        }
        for (send in expiredSends) {
            settleTerminal(send, terminalStateForDeadline(send.attemptCount), nowEpoch)
        }
        return expiredSends.size
    }

    private fun settleTerminal(send: TrackedSend, terminalState: F10DeliveryState, nowEpoch: Long) {
        if (send.state.isTerminal) return
        send.state = terminalState
        send.activeRound = null
        send.listenOnly = false
        send.nextRetryAtMonotonicMillis = Long.MAX_VALUE
        routeFeedback.clearRetryBypass(send.key.destinationId, send.key.messageId)
        outboxHook.onTerminal(send.key, terminalState, send.attemptCount, nowEpoch)
        eventListener.onDeliveryEvent(
            F10DeliveryEvent(send.key, terminalState, send.attemptCount, nowEpoch),
        )
    }

    private fun tryGenerateDistinctAttemptId(excluded: Set<F10AttemptId>): F10AttemptId? {
        repeat(MAX_ATTEMPT_ID_GENERATIONS) {
            val candidate = try {
                attemptIdGenerator.nextAttemptId()
            } catch (_: Throwable) {
                return null
            }
            if (candidate !in excluded) return candidate
        }
        return null
    }

    private fun terminalStateForDeadline(attemptCount: Int): F10DeliveryState =
        if (attemptCount > 0) F10DeliveryState.UNCONFIRMED else F10DeliveryState.EXPIRED

    private fun isValidLifetime(createdAtEpochSeconds: Long, expiresAtEpochSeconds: Long): Boolean {
        if (expiresAtEpochSeconds <= createdAtEpochSeconds) return false
        if (createdAtEpochSeconds <= Long.MAX_VALUE - policy.maxLifetimeSeconds &&
            expiresAtEpochSeconds > createdAtEpochSeconds + policy.maxLifetimeSeconds
        ) {
            return false
        }
        return true
    }

    private fun isExpired(expiresAtEpochSeconds: Long, nowEpochMillis: Long): Boolean =
        remainingPacketLifetimeMillis(expiresAtEpochSeconds, nowEpochMillis) <= 0L

    private fun remainingPacketLifetimeMillis(expiresAtEpochSeconds: Long, nowEpochMillis: Long): Long {
        val expiresAtEpochMillis = safeEpochMillis(expiresAtEpochSeconds)
        if (expiresAtEpochMillis == Long.MAX_VALUE && nowEpochMillis < 0L) {
            return Long.MAX_VALUE
        }
        if (expiresAtEpochMillis <= nowEpochMillis) {
            return 0L
        }
        val remaining = expiresAtEpochMillis - nowEpochMillis
        return if (remaining < 0L) Long.MAX_VALUE else remaining
    }

    private fun safeEpochMillis(epochSeconds: Long): Long = when {
        epochSeconds > MAX_EPOCH_SECONDS -> Long.MAX_VALUE
        epochSeconds < MIN_EPOCH_SECONDS -> Long.MIN_VALUE
        else -> epochSeconds * MILLIS_PER_SECOND
    }

    private fun safeAddMillis(base: Long, delta: Long): Long {
        if (delta <= 0L) return base
        return if (base > Long.MAX_VALUE - delta) Long.MAX_VALUE else base + delta
    }

    private fun safeAddSeconds(base: Long, delta: Long): Long {
        if (delta <= 0L) return base
        return if (base > Long.MAX_VALUE - delta) Long.MAX_VALUE else base + delta
    }

    private fun floorSeconds(epochMillis: Long): Long =
        if (epochMillis >= 0L) epochMillis / MILLIS_PER_SECOND else (epochMillis - 999L) / MILLIS_PER_SECOND

    private companion object {
        const val MILLIS_PER_SECOND: Long = 1_000L
        const val MAX_EPOCH_SECONDS: Long = Long.MAX_VALUE / MILLIS_PER_SECOND
        const val MIN_EPOCH_SECONDS: Long = Long.MIN_VALUE / MILLIS_PER_SECOND
        const val MAX_ATTEMPT_ID_GENERATIONS: Int = 8
    }
}
