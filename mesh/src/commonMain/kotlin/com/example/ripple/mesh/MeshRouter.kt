package com.example.ripple.mesh

/** A snapshot of one verified neighbour, regardless of the number of radio links. */
internal class Neighbour(id: ByteArray, val writable: Boolean = true) {
    val node = id.nodeKey()
}

private fun ByteArray.nodeKey(): String {
    require(size == 16)
    return toHexString()
}

internal sealed interface Route {
    data object Local : Route
    data object Duplicate : Route
    data object Expired : Route
    data object HopLimit : Route
    data object Full : Route
    data object Inactive : Route

    /** An empty list lets the relay queue retain the attempt until a link opens. */
    class Forward(val attempt: Forwarding, val writes: List<Write>) : Route
}

internal class Write(val peer: Neighbour, val frame: ByteArray) {
    internal val token = Any()
}

internal data class AttemptKey(val source: String, val attempt: String)

internal class Forwarding internal constructor(
    internal val key: AttemptKey,
    internal val packet: Packet.Routed,
    internal val token: Any,
)

/** Confine calls to the mesh event loop. Only pass verified links and decoded packets. */
internal class MeshRouter(localId: ByteArray, private val capacity: Int = 4096) {
    private val local = localId.nodeKey()
    private val records = linkedMapOf<AttemptKey, Record>()

    init {
        require(capacity in 1..4096)
    }

    // Keep only metadata in the duplicate cache. The relay queue owns the payload.
    private class Record(val expiresAt: Long) {
        val seen = mutableSetOf<String>()
        val pending = mutableMapOf<String, Any>()
        val token = Any()
        var queued = false
        val pinned get() = queued || pending.isNotEmpty()
    }

    fun expire(nowSeconds: Long) {
        val iterator = records.iterator()
        while (iterator.hasNext()) {
            val record = iterator.next().value
            if (nowSeconds >= record.expiresAt) {
                iterator.remove()
            }
        }
    }

    /** Omit ingress only for a locally originated transmission round. */
    fun route(
        packet: Packet.Routed,
        nowSeconds: Long,
        neighbours: List<Neighbour>,
        ingress: Neighbour? = null,
        hint: Neighbour? = null,
    ): Route {
        expire(nowSeconds)
        if (packet.isExpired(nowSeconds)) return Route.Expired
        val key = AttemptKey(packet.sourceId.nodeKey(), packet.attemptId.nodeKey())
        if (ingress == null) require(key.source == local)
        val previous = records[key]
        if (previous != null) {
            if (ingress != null) previous.seen.add(ingress.node)
            return Route.Duplicate
        }
        if (records.size == capacity) {
            val oldest = records.entries.firstOrNull { !it.value.pinned } ?: return Route.Full
            records.remove(oldest.key)
        }
        val record = Record(packet.expiresAt)
        records[key] = record
        if (ingress != null) record.seen.add(ingress.node)
        if (packet.destinationId.nodeKey() == local) return Route.Local
        if (packet.hopsLeft == 0) return Route.HopLimit

        val attempt = Forwarding(key, packet, record.token)
        return resume(attempt, nowSeconds, neighbours, hint)
    }

    /** Reconsider a retained copy after topology changes or a failed write. */
    fun resume(
        attempt: Forwarding,
        nowSeconds: Long,
        neighbours: List<Neighbour>,
        hint: Neighbour? = null,
    ): Route {
        if (attempt.packet.isExpired(nowSeconds)) {
            expire(nowSeconds)
            return Route.Expired
        }
        if (records[attempt.key]?.token !== attempt.token) return Route.Inactive
        val record = records.getValue(attempt.key)
        val eligible = neighbours.filter {
            it.writable && it.node != local && it.node !in record.seen && it.node !in record.pending
        }.distinctBy { it.node }
        val destination = attempt.packet.destinationId.nodeKey()
        val preferred = eligible.find { it.node == destination }
            ?: eligible.find { it.node == hint?.node }
        val targets = if (preferred == null) eligible else listOf(preferred)
        val writes = targets.map { peer ->
            // F6 spends one hop from the same inbound budget for each copy.
            Write(peer, PacketCodec.encode(attempt.packet, nowSeconds)).also {
                record.pending[peer.node] = it.token
            }
        }
        return Route.Forward(attempt, writes)
    }

    fun setQueued(attempt: Forwarding, queued: Boolean) {
        val record = records[attempt.key] ?: return
        if (record.token === attempt.token) record.queued = queued
    }

    fun complete(attempt: Forwarding, write: Write, success: Boolean) {
        val record = records[attempt.key] ?: return
        if (record.token !== attempt.token || record.pending[write.peer.node] !== write.token) return
        record.pending.remove(write.peer.node)
        if (success) record.seen.add(write.peer.node)
    }
}
