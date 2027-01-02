package com.example.ripple.mesh

internal enum class TransportKind { NEARBY, DIRECT_FALLBACK }
internal enum class LinkPhase { DISCOVERED, CONNECTING, VERIFYING, ACTIVE, DISCONNECTED }

/**
 * F4 owns one bounded writer per session. Match transfers by endpoint and payload ID
 * and invoke the callback on the mesh event loop only on terminal success or failure.
 * Return false for immediate rejection. Each payload contains one complete F6 frame.
 */
internal interface LinkPort {
    val healthy: Boolean
    fun submit(frame: ByteArray, completed: (Boolean) -> Unit): Boolean
    fun close()
}

/** Identity supplies fresh nonces and binds both HELLO bodies to the proof. */
internal interface LinkIdentity {
    fun freshNonce(): ByteArray
    fun prove(localHello: ByteArray, remoteHello: ByteArray): ByteArray
    fun verify(localHello: ByteArray, remoteHello: ByteArray, proof: ByteArray): Boolean
}

/** Serialize events per node. Call tick at setup deadlines using the same monotonic clock. */
internal class PeerLinks(
    localId: ByteArray,
    private val desktop: Boolean,
    private val identity: LinkIdentity,
    private val monotonicMillis: () -> Long,
) {
    private val node = localId.copyOf()
    private val sessions = mutableSetOf<Session>()

    init {
        require(node.size == 16)
    }

    inner class Session internal constructor(
        val endpoint: String,
        val transport: TransportKind,
        private val initiatedHere: Boolean,
        private val port: LinkPort,
    ) {
        var phase = LinkPhase.DISCOVERED
            private set
        private var started = 0L
        private var hello = byteArrayOf()
        private var remote = byteArrayOf()
        private var rank = ""
        private var verified = false
        private val transfers = mutableMapOf<Any, (Boolean) -> Unit>()
        internal var peerId = ""
            private set
        internal val pending get() = phase == LinkPhase.CONNECTING || phase == LinkPhase.VERIFYING
        internal val usable get() = phase == LinkPhase.ACTIVE && port.healthy

        /** The previous hop comes from this verified session, even for relayed packets. */
        val verifiedNeighbour: Neighbour?
            get() = if (phase == LinkPhase.ACTIVE) Neighbour(peerId.hexToByteArray(), usable) else null

        val offersDesktopService: Boolean
            get() = phase == LinkPhase.ACTIVE && (remote[16].toInt() and 4) != 0

        fun connect(): Boolean {
            tick()
            if (phase != LinkPhase.DISCOVERED) return false
            if (sessions.count { it.pending } >= 4) return false
            if (sessions.any { it.pending && it.endpoint == endpoint }) return false
            sessions.add(this)
            phase = LinkPhase.CONNECTING
            started = monotonicMillis()
            return true
        }

        internal fun checkDeadline(now: Long) {
            if (pending && now - started >= 30_000L) disconnect()
        }

        fun connected() {
            checkDeadline(monotonicMillis())
            if (phase != LinkPhase.CONNECTING) return
            phase = LinkPhase.VERIFYING
            started = monotonicMillis()
            handshake {
                val nonce = identity.freshNonce()
                require(nonce.size == 16)
                val capabilities = if (desktop) 4 else 0
                hello = node + capabilities.toByte() + nonce
                sendControl(Kind.HELLO, hello)
            }
        }

        private fun sendControl(kind: Kind, body: ByteArray) {
            val frame = PacketCodec.encode(Packet.Control(kind, body), 0)
            submit(frame) { success ->
                if (!success) disconnect() else activateIfReady()
            }
        }

        private inline fun handshake(action: () -> Unit) {
            try {
                action()
                checkDeadline(monotonicMillis())
            } catch (error: Exception) {
                disconnect()
                if (error is kotlin.coroutines.cancellation.CancellationException) throw error
            }
        }

        /** Handshake frames stay here. Only verified application traffic reaches the caller. */
        fun receive(frame: ByteArray, nowSeconds: Long): Packet? {
            checkDeadline(monotonicMillis())
            if (phase == LinkPhase.ACTIVE) {
                val packet = try {
                    PacketCodec.decode(frame, true, nowSeconds)
                } catch (_: IllegalArgumentException) {
                    if (frame.size >= 5 && frame[4].toInt() != VERSION) disconnect()
                    return null
                }
                if (packet.kind != Kind.HELLO && packet.kind != Kind.AUTH) return packet
                disconnect()
                return null
            }
            if (phase != LinkPhase.VERIFYING) return null
            handshake {
                val packet = PacketCodec.decode(frame, false, nowSeconds) as Packet.Control
                when (packet.kind) {
                    Kind.HELLO -> {
                        require(remote.isEmpty())
                        remote = packet.body
                        require(!remote.copyOfRange(0, 16).contentEquals(node))
                        sendControl(Kind.AUTH, identity.prove(hello.copyOf(), remote.copyOf()))
                    }
                    Kind.AUTH -> {
                        require(remote.isNotEmpty() && !verified)
                        require(identity.verify(hello.copyOf(), remote.copyOf(), packet.body))
                        verified = true
                        activateIfReady()
                    }
                    else -> error("Unexpected handshake frame")
                }
            }
            return null
        }

        private fun activateIfReady() {
            checkDeadline(monotonicMillis())
            if (phase != LinkPhase.VERIFYING || !verified || transfers.isNotEmpty()) return
            peerId = remote.copyOfRange(0, 16).toHexString()
            val initiator = if (initiatedHere) hello else remote
            // Fixed-width hexadecimal preserves unsigned byte ordering.
            rank = initiator.copyOfRange(17, 33).toHexString() +
                initiator.copyOfRange(0, 16).toHexString()
            val previous = sessions.firstOrNull {
                it.phase == LinkPhase.ACTIVE && it.peerId == peerId && it.transport == transport
            }
            if (previous != null && previous.rank <= rank) {
                disconnect()
                return
            }
            phase = LinkPhase.ACTIVE
            previous?.disconnect()
        }

        internal fun write(frame: ByteArray, completed: (Boolean) -> Unit) {
            if (!usable) return completed(false)
            submit(frame, completed)
        }

        private fun submit(frame: ByteArray, completed: (Boolean) -> Unit) {
            val token = Any()
            transfers[token] = completed
            val accepted = try {
                port.submit(frame.copyOf()) { success -> transfers.remove(token)?.invoke(success) }
            } catch (error: Exception) {
                if (error is kotlin.coroutines.cancellation.CancellationException) {
                    transfers.remove(token)
                    throw error
                }
                if (token !in transfers) throw error
                false
            }
            if (!accepted) transfers.remove(token)?.invoke(false)
        }

        fun disconnect() {
            if (phase == LinkPhase.DISCONNECTED) return
            phase = LinkPhase.DISCONNECTED
            sessions.remove(this)
            val outstanding = transfers.values.toList()
            transfers.clear()
            try {
                port.close()
            } finally {
                outstanding.forEach { it(false) }
            }
        }
    }

    fun tick() {
        val now = monotonicMillis()
        sessions.toList().forEach { it.checkDeadline(now) }
    }

    fun neighbours(): List<Neighbour> = sessions.filter { it.phase == LinkPhase.ACTIVE }
        .groupBy { it.peerId }
        .map { (id, links) -> Neighbour(id.hexToByteArray(), links.any { it.usable }) }

    /** Retry the same bytes once on a different verified session. Nearby chooses its medium. */
    fun send(write: Write, completed: (Boolean) -> Unit) {
        fun eligibleLink(exclude: Session? = null) = sessions.firstOrNull {
            it !== exclude && it.peerId == write.peer.node && it.usable
        }
        val primary = eligibleLink() ?: return completed(false)
        primary.write(write.frame) { success ->
            if (success) {
                completed(true)
            } else {
                val alternate = eligibleLink(primary)
                if (alternate == null) completed(false) else alternate.write(write.frame, completed)
            }
        }
    }
}
