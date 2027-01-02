package com.example.ripple.mesh.routing

/**
 * Deterministic test clock inside `mesh/src/commonTest/` only.
 *
 * Advances monotonic and UTC epoch clocks together by default, while allowing
 * independent wall-clock skew to prove local expiry uses monotonic time.
 */
internal class FakeF8Clock(
    initialMonotonicMillis: Long = 10_000L,
    initialEpochMillis: Long = 1_700_000_000_000L,
) : F8Clock {
    private var monotonic: Long = initialMonotonicMillis
    private var epoch: Long = initialEpochMillis

    override fun monotonicMillis(): Long = monotonic

    override fun epochMillis(): Long = epoch

    fun currentEpochSeconds(): Long = epoch / 1_000L

    fun advanceMillis(deltaMillis: Long) {
        require(deltaMillis >= 0L) { "deltaMillis must be non-negative" }
        monotonic += deltaMillis
        epoch += deltaMillis
    }

    fun advanceSeconds(deltaSeconds: Long) = advanceMillis(deltaSeconds * 1_000L)

    fun shiftWallClockMillis(deltaMillis: Long) {
        epoch += deltaMillis
    }
}

internal fun testNodeId(label: String): F8NodeId = F8NodeId(padded16(label, 0x01))

internal fun testMessageId(label: String): F8MessageId = F8MessageId(padded16(label, 0x02))

internal fun testNeighbourId(label: String): F8NeighbourId = F8NeighbourId(padded16(label, 0x01))

private fun padded16(label: String, domainTag: Byte): ByteArray {
    val out = ByteArray(16)
    out[0] = domainTag
    val encoded = label.encodeToByteArray()
    val copyLen = minOf(encoded.size, 15)
    encoded.copyInto(out, destinationOffset = 1, startIndex = 0, endIndex = copyLen)
    return out
}

internal enum class FakePacketKind {
    DATA,
    ACK,
}

internal data class FakePacket(
    val kind: FakePacketKind,
    val sourceId: F8NodeId,
    val destinationId: F8NodeId,
    val messageId: F8MessageId,
    val attemptId: Int,
    val expiresAtEpochSeconds: Long,
    val hopsLeft: Int,
    val isVerified: Boolean = true,
)

internal data class FakeTransmission(
    val kind: FakePacketKind,
    val from: F8NodeId,
    val to: F8NodeId,
    val messageId: F8MessageId,
    val attemptId: Int,
    val deliveredHopsLeft: Int,
)

/**
 * Minimal deterministic topology simulator inside `mesh/src/commonTest/` only.
 *
 * Models F5 link state, F6 packet fields, F7 duplicate control/hop decrement/flooding,
 * and F10 pending sends + ACK verification solely to exercise the real F8 coordinator
 * end-to-end without hardware, coroutines, or other teams' modules.
 */
internal class FakeF8Topology(
    private val clock: FakeF8Clock,
    private val useF8Hints: Boolean = true,
    private val policy: F8Policy = F8Policy(),
) {
    private data class QueuedFrame(
        val from: F8NodeId,
        val to: F8NodeId,
        val packet: FakePacket,
    )

    private class NodeState(
        val id: F8NodeId,
        val links: MutableMap<F8NodeId, F8NeighbourStatus> = LinkedHashMap(),
        val pendingSends: MutableSet<F8RetryKey> = LinkedHashSet(),
        val seenAttempts: MutableMap<Pair<F8NodeId, Int>, MutableSet<F8NeighbourId>> = LinkedHashMap(),
        val acceptedMessages: MutableSet<Pair<F8NodeId, F8MessageId>> = LinkedHashSet(),
        val verifiedAcksReceived: MutableList<FakePacket> = mutableListOf(),
    ) {
        lateinit var coordinator: F8ReturnPathCoordinator
    }

    private val nodes = LinkedHashMap<F8NodeId, NodeState>()
    private val queue = ArrayDeque<QueuedFrame>()
    private val transmissions = mutableListOf<FakeTransmission>()
    private var nextAttemptId = 1

    /** Optional hook to drop a specific hop `(from, to, kind)` while keeping the link visible. */
    var dropPredicate: ((from: F8NodeId, to: F8NodeId, packet: FakePacket) -> Boolean)? = null

    /** Optional priority comparator applied per flush step to force deterministic routing order. */
    var deliveryPriority: ((from: F8NodeId, to: F8NodeId, packet: FakePacket) -> Int)? = null

    val recordedTransmissions: List<FakeTransmission>
        get() = transmissions.toList()

    fun clearTransmissions() {
        transmissions.clear()
    }

    fun addNode(id: F8NodeId): F8ReturnPathCoordinator {
        val state = nodes.getOrPut(id) {
            val created = NodeState(id)
            created.coordinator = F8ReturnPathCoordinator(
                localNodeId = id,
                clock = clock,
                neighbourEligibility = { neighbourId ->
                    val peerNode = F8NodeId(neighbourId.toByteArray())
                    created.links[peerNode] ?: F8NeighbourStatus.DISCONNECTED
                },
                directPeerLookup = { destinationId ->
                    if (destinationId in created.links) F8NeighbourId(destinationId.toByteArray()) else null
                },
                pendingSendMatcher = { destinationId, messageId ->
                    F8RetryKey(destinationId, messageId) in created.pendingSends
                },
                policy = policy,
            )
            created
        }
        return state.coordinator
    }

    fun coordinatorOf(id: F8NodeId): F8ReturnPathCoordinator = nodes.getValue(id).coordinator

    fun connect(a: F8NodeId, b: F8NodeId, status: F8NeighbourStatus = F8NeighbourStatus.ELIGIBLE) {
        addNode(a)
        addNode(b)
        nodes.getValue(a).links[b] = status
        nodes.getValue(b).links[a] = status
    }

    fun setLinkStatus(a: F8NodeId, b: F8NodeId, status: F8NeighbourStatus) {
        nodes.getValue(a).links[b] = status
        nodes.getValue(b).links[a] = status
    }

    fun disconnect(a: F8NodeId, b: F8NodeId) {
        val nodeA = nodes[a]
        val nodeB = nodes[b]
        nodeA?.links?.remove(b)
        nodeB?.links?.remove(a)
        nodeA?.coordinator?.onNeighbourDisconnected(F8NeighbourId(b.toByteArray()))
        nodeB?.coordinator?.onNeighbourDisconnected(F8NeighbourId(a.toByteArray()))
    }

    fun removeNode(nodeId: F8NodeId) {
        val neighbours = nodes[nodeId]?.links?.keys?.toList().orEmpty()
        for (neighbour in neighbours) {
            disconnect(nodeId, neighbour)
        }
    }

    fun acceptedMessagesAt(nodeId: F8NodeId): Set<Pair<F8NodeId, F8MessageId>> =
        nodes.getValue(nodeId).acceptedMessages.toSet()

    fun verifiedAcksAt(nodeId: F8NodeId): List<FakePacket> =
        nodes.getValue(nodeId).verifiedAcksReceived.toList()

    fun sendData(
        source: F8NodeId,
        destination: F8NodeId,
        messageId: F8MessageId,
        lifetimeSeconds: Long = 600L,
        registerPendingSend: Boolean = true,
    ): Int {
        val sourceNode = nodes.getValue(source)
        val attemptId = nextAttemptId++
        val expiresAt = clock.currentEpochSeconds() + lifetimeSeconds
        val packet = FakePacket(
            kind = FakePacketKind.DATA,
            sourceId = source,
            destinationId = destination,
            messageId = messageId,
            attemptId = attemptId,
            expiresAtEpochSeconds = expiresAt,
            hopsLeft = policy.maxHops,
        )
        if (registerPendingSend) {
            sourceNode.pendingSends.add(F8RetryKey(destination, messageId))
        }
        sourceNode.seenAttempts[source to attemptId] = LinkedHashSet()
        forwardData(sourceNode, packet, incomingNeighbour = null, bypassRouteHint = false)
        drain()
        return attemptId
    }

    fun triggerReceiptTimeout(
        source: F8NodeId,
        destination: F8NodeId,
        messageId: F8MessageId,
        failedNextHop: F8NeighbourId? = null,
    ) {
        nodes.getValue(source).coordinator.onReceiptTimeout(
            destinationId = destination,
            messageId = messageId,
            failedNextHop = failedNextHop,
        )
    }

    private fun drain() {
        while (queue.isNotEmpty()) {
            val next = if (deliveryPriority != null && queue.size > 1) {
                var bestIdx = 0
                var bestPriority = deliveryPriority!!.invoke(
                    queue[0].from,
                    queue[0].to,
                    queue[0].packet,
                )
                for (i in 1 until queue.size) {
                    val candidate = queue[i]
                    val p = deliveryPriority!!.invoke(candidate.from, candidate.to, candidate.packet)
                    if (p < bestPriority) {
                        bestPriority = p
                        bestIdx = i
                    }
                }
                queue.removeAt(bestIdx)
            } else {
                queue.removeFirst()
            }
            deliver(next)
        }
    }

    private fun deliver(frame: QueuedFrame) {
        val receiver = nodes[frame.to] ?: return
        val linkStatus = receiver.links[frame.from]
        if (linkStatus == null || linkStatus == F8NeighbourStatus.DISCONNECTED) return
        val ingress = F8NeighbourId(frame.from.toByteArray())
        val packet = frame.packet
        val attemptKey = packet.sourceId to packet.attemptId
        val seenForAttempt = receiver.seenAttempts.getOrPut(attemptKey) { LinkedHashSet() }
        val isDuplicate = seenForAttempt.isNotEmpty()
        seenForAttempt.add(ingress)

        if (packet.kind == FakePacketKind.DATA) {
            if (useF8Hints) {
                receiver.coordinator.onDataReceived(
                    F8DataObservation(
                        sourceId = packet.sourceId,
                        destinationId = packet.destinationId,
                        messageId = packet.messageId,
                        incomingNeighbour = ingress,
                        expiresAtEpochSeconds = packet.expiresAtEpochSeconds,
                        hopsLeft = packet.hopsLeft,
                    )
                )
            }
            if (isDuplicate) return

            if (packet.destinationId == receiver.id) {
                val msgKey = packet.sourceId to packet.messageId
                if (receiver.acceptedMessages.add(msgKey)) {
                    val ack = FakePacket(
                        kind = FakePacketKind.ACK,
                        sourceId = receiver.id,
                        destinationId = packet.sourceId,
                        messageId = packet.messageId,
                        attemptId = nextAttemptId++,
                        expiresAtEpochSeconds = packet.expiresAtEpochSeconds,
                        hopsLeft = policy.maxHops,
                        isVerified = true,
                    )
                    receiver.seenAttempts[ack.sourceId to ack.attemptId] = LinkedHashSet()
                    forwardAck(receiver, ack, incomingNeighbour = null)
                }
                return
            }

            if (packet.hopsLeft <= 0) return
            forwardData(receiver, packet, incomingNeighbour = ingress, bypassRouteHint = false)
        } else {
            if (packet.destinationId == receiver.id) {
                val retryKey = F8RetryKey(packet.sourceId, packet.messageId)
                if (useF8Hints) {
                    val learned = receiver.coordinator.onAckReceived(
                        F8AckObservation(
                            sourceId = packet.sourceId,
                            destinationId = packet.destinationId,
                            messageId = packet.messageId,
                            incomingNeighbour = ingress,
                            expiresAtEpochSeconds = packet.expiresAtEpochSeconds,
                            hopsLeft = packet.hopsLeft,
                            isVerified = packet.isVerified,
                        )
                    )
                    if (learned == F8LearnResult.LEARNED) {
                        receiver.pendingSends.remove(retryKey)
                        receiver.verifiedAcksReceived.add(packet)
                    }
                } else if (packet.isVerified && receiver.pendingSends.remove(retryKey)) {
                    receiver.verifiedAcksReceived.add(packet)
                }
                return
            }

            if (isDuplicate || packet.hopsLeft <= 0) return
            forwardAck(receiver, packet, incomingNeighbour = ingress)
        }
    }

    private fun forwardData(
        node: NodeState,
        packet: FakePacket,
        incomingNeighbour: F8NeighbourId?,
        bypassRouteHint: Boolean,
    ) {
        if (packet.hopsLeft <= 0) return
        val seen = node.seenAttempts[packet.sourceId to packet.attemptId].orEmpty()
        val excluded = if (incomingNeighbour != null) seen + incomingNeighbour else seen

        val targets = if (useF8Hints) {
            when (
                val resolution = node.coordinator.resolveDataNextHops(
                    F8DataHintRequest(
                        destinationId = packet.destinationId,
                        messageId = packet.messageId,
                        remainingHops = packet.hopsLeft,
                        excludedNeighbours = excluded,
                        bypassRouteHint = bypassRouteHint,
                    )
                ) { excludedSet, _ -> eligibleNeighbours(node, excludedSet) }
            ) {
                is F8NextHopResolution.Hinted -> listOf(resolution.nextHop)
                is F8NextHopResolution.Fallback -> resolution.targets
                is F8NextHopResolution.Stop -> {
                    if (resolution.reason == F8FallbackReason.DIRECT_LINK_PREFERRED) {
                        listOf(F8NeighbourId(packet.destinationId.toByteArray()))
                    } else {
                        emptyList()
                    }
                }
            }
        } else {
            val directPeer = node.links[packet.destinationId]
            val directNeighbour = F8NeighbourId(packet.destinationId.toByteArray())
            if (directPeer == F8NeighbourStatus.ELIGIBLE && directNeighbour !in excluded) {
                listOf(directNeighbour)
            } else {
                eligibleNeighbours(node, excluded)
            }
        }

        for (target in targets) {
            enqueue(node.id, F8NodeId(target.toByteArray()), packet)
        }
    }

    private fun forwardAck(
        node: NodeState,
        packet: FakePacket,
        incomingNeighbour: F8NeighbourId?,
    ) {
        if (packet.hopsLeft <= 0) return
        val seen = node.seenAttempts[packet.sourceId to packet.attemptId].orEmpty()
        val excluded = if (incomingNeighbour != null) seen + incomingNeighbour else seen

        val targets = if (useF8Hints) {
            when (
                val resolution = node.coordinator.resolveAckNextHops(
                    F8AckHintRequest(
                        ackSourceId = packet.sourceId,
                        ackDestinationId = packet.destinationId,
                        messageId = packet.messageId,
                        remainingHops = packet.hopsLeft,
                        incomingNeighbour = incomingNeighbour,
                        excludedNeighbours = excluded,
                    )
                ) { excludedSet, _ -> eligibleNeighbours(node, excludedSet) }
            ) {
                is F8NextHopResolution.Hinted -> listOf(resolution.nextHop)
                is F8NextHopResolution.Fallback -> resolution.targets
                is F8NextHopResolution.Stop -> {
                    if (resolution.reason == F8FallbackReason.DIRECT_LINK_PREFERRED) {
                        listOf(F8NeighbourId(packet.destinationId.toByteArray()))
                    } else {
                        emptyList()
                    }
                }
            }
        } else {
            val directPeer = node.links[packet.destinationId]
            val directNeighbour = F8NeighbourId(packet.destinationId.toByteArray())
            if (directPeer == F8NeighbourStatus.ELIGIBLE && directNeighbour !in excluded) {
                listOf(directNeighbour)
            } else {
                eligibleNeighbours(node, excluded)
            }
        }

        for (target in targets) {
            enqueue(node.id, F8NodeId(target.toByteArray()), packet)
        }
    }

    private fun eligibleNeighbours(node: NodeState, excluded: Set<F8NeighbourId>): List<F8NeighbourId> =
        node.links.entries
            .filter { (peerId, status) ->
                status == F8NeighbourStatus.ELIGIBLE &&
                    F8NeighbourId(peerId.toByteArray()) !in excluded
            }
            .map { (peerId, _) -> F8NeighbourId(peerId.toByteArray()) }

    private fun enqueue(from: F8NodeId, to: F8NodeId, packet: FakePacket) {
        val nextHopsLeft = packet.hopsLeft - 1
        require(nextHopsLeft >= 0) { "Attempted to transmit with negative hopsLeft" }
        val forwarded = packet.copy(hopsLeft = nextHopsLeft)
        transmissions.add(
            FakeTransmission(
                kind = forwarded.kind,
                from = from,
                to = to,
                messageId = forwarded.messageId,
                attemptId = forwarded.attemptId,
                deliveredHopsLeft = nextHopsLeft,
            )
        )
        if (dropPredicate?.invoke(from, to, forwarded) == true) {
            return
        }
        queue.addLast(QueuedFrame(from, to, forwarded))
    }
}
