package com.example.ripple.mesh.desktop

/** A v1 identifier with value equality, including across reconnects. */
internal class DesktopId(bytes: ByteArray) {
    private val value = bytes.copyOf()
    init { require(value.size == 16) }
    fun bytes() = value.copyOf()
    override fun equals(other: Any?) = other is DesktopId && value.contentEquals(other.value)
    override fun hashCode() = value.contentHashCode()
}

internal data class RequestKey(val sender: DesktopId, val message: DesktopId)

internal enum class Acceptance { ACCEPTED, ALREADY_ACCEPTED, REJECTED, STORAGE_FAILED }

/** Commit the job and its unique key atomically. Keep the key through request expiry. */
internal interface DesktopInbox {
    fun commit(key: RequestKey, sealedRequest: ByteArray, expiresAt: Long): Acceptance
    fun hasJob(key: RequestKey): Boolean
}

/** The application seals each part against these fields before it enters the outbox. */
internal data class ReplyHeader(
    val source: DesktopId,
    val destination: DesktopId,
    val message: DesktopId,
    val createdAt: Long,
    val expiresAt: Long,
)

internal fun interface ReplyOutbox {
    /** Atomically reserve a unique message ID and enqueue new DATA for F9/F10.
     * Reject duplicates and capacity failures. Success is not a delivery receipt. */
    fun enqueue(header: ReplyHeader, sealedPart: ByteArray): Boolean
}

/**
 * Called on the mesh event loop. The packet type stays with F6/F10 so the
 * original protected bytes, timestamps and ingress survive without re-encoding.
 */
internal fun interface VerifiedRequestSink {
    fun accept(key: RequestKey, payload: ByteArray, expiresAt: Long): Acceptance
}

internal interface DesktopPackets<P> {
    fun destination(packet: P): DesktopId
    fun isAck(packet: P): Boolean

    /** Invoke the bound sink only after F10 verifies the envelope and deadline.
     * Route a protected ACK for ACCEPTED and ALREADY_ACCEPTED only. */
    fun handleData(packet: P, ingress: DesktopId)
    fun handleAck(packet: P, ingress: DesktopId)
}

internal class DesktopEndpoint<P>(
    private val local: DesktopId,
    private val inbox: DesktopInbox,
    private val outbox: ReplyOutbox,
    bindPackets: (VerifiedRequestSink) -> DesktopPackets<P>,
    private val nowSeconds: () -> Long,
) {
    private val packets = bindPackets(VerifiedRequestSink(::accept))

    // Each transport connection owns a distinct handle, even for a reused Nearby ID.
    private val links = mutableMapOf<DesktopId, Link>()

    inner class Link internal constructor(private val neighbour: DesktopId) {
        val active get() = links[neighbour] === this
        val desktopCapability get() = if (active) 4 else 0

        /** Only decoded routed DATA/ACK from this verified session may enter here. */
        fun receive(packet: P) {
            if (!active || packets.destination(packet) != local) return
            if (packets.isAck(packet)) packets.handleAck(packet, neighbour)
            else packets.handleData(packet, neighbour)
        }

        fun disconnected() {
            if (active) links.remove(neighbour)
        }
    }

    /** F5 calls this only for the verified, selected session after each handshake. */
    fun onVerified(neighbour: DesktopId): Link {
        require(neighbour != local)
        return Link(neighbour).also { links[neighbour] = it }
    }

    private fun accept(key: RequestKey, payload: ByteArray, expiresAt: Long): Acceptance {
        if (key.sender == local || payload.size !in 1..8117 || expiresAt <= nowSeconds()) {
            return Acceptance.REJECTED
        }
        return inbox.commit(key, payload.copyOf(), expiresAt)
    }

    /** Replies may be ready long after acceptance, including while a link is down.
     * Each part gets its own send, deadline, retry budget and verified ACK via F10. */
    fun sendPart(
        request: RequestKey,
        message: DesktopId,
        seal: (ReplyHeader) -> ByteArray?,
    ): Boolean {
        if (message == request.message || !inbox.hasJob(request)) return false
        val now = nowSeconds()
        if (now !in 0L..(0xffffffffL - 600)) return false
        val header = ReplyHeader(local, request.sender, message, now, now + 600)
        val bytes = seal(header) ?: return false
        if (bytes.size !in 1..8117 || nowSeconds() >= header.expiresAt) return false
        return outbox.enqueue(header, bytes.copyOf())
    }
}
