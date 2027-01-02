package com.example.ripple.mesh.benchmark

import kotlin.math.ceil

internal data class Message(val id: String, val from: Char, val to: Char, val size: Int = 128) {
    init {
        require(size in 1..8117 && from != to)
    }
}

internal data class Frame(val message: Message, val round: Int, val ack: Boolean = false) {
    val destination get() = if (ack) message.from else message.to
    val bytes get() = 79 + if (ack) 32 else message.size
}

internal data class Write(val frame: Frame, val from: Char, val to: Char, val time: Long)

internal class Measurements {
    var submitted = 0
    var transmissions = 0
    var bytes = 0L
    var drops = 0
    var retries = 0
    val commits = mutableMapOf<Message, Int>() // first arrival distance
    val receipts = mutableMapOf<Message, Long>() // elapsed milliseconds

    val bytesPerDelivery get() = if (commits.isEmpty()) null else bytes.toDouble() / commits.size
    private val times get() = receipts.values.sorted()
    val median get() = times.takeIf { it.isNotEmpty() }?.let {
        (it[(it.size - 1) / 2] + it[it.size / 2]) / 2.0
    }
    val p95 get() = times.takeIf { it.isNotEmpty() }?.let { it[ceil(it.size * .95).toInt() - 1] }

    fun report() = listOf(submitted, commits.size, receipts.size, median, p95, transmissions,
        bytes, bytesPerDelivery, commits.values.average().takeUnless { it.isNaN() }, drops, retries)
        .joinToString(",") { it?.toString() ?: "NA" }
}

// Test model only. A null delay loses a write. All times are virtual milliseconds.
internal class MeshSimulation(
    links: List<String>,
    private val reuse: Boolean,
    private val verify: (Write) -> Boolean = { true },
    private val delay: (Write) -> Long? = { 10L },
) {
    private val neighbours = links.flatMap { listOf(it[0] to it[1], it[1] to it[0]) }
        .groupBy({ it.first }, { it.second })
    private data class Event(val time: Long, val action: () -> Unit)
    private val events = mutableListOf<Event>()
    private val seen = mutableSetOf<Pair<Char, Frame>>()
    private val reverse = mutableMapOf<Pair<Char, Message>, Char>()
    private val hints = mutableMapOf<Pair<Char, Char>, Pair<Char, Long>>()
    private val starts = mutableMapOf<Message, Long>()
    val metrics = Measurements()
    var now = 0L
        private set

    fun submit(message: Message, at: Long = now) {
        require(at >= now && starts.keys.none { it.from == message.from && it.id == message.id })
        starts[message] = at
        metrics.submitted++
        // Absolute offsets for successive waits of 15, 30 and 60 seconds.
        listOf(0L, 15000L, 45000L, 105000L).forEachIndexed { round, offset ->
            events += Event(at + offset) {
                if (message !in metrics.receipts) {
                    if (round > 0) {
                        metrics.retries++
                        hints.remove(message.from to message.to)
                    }
                    forward(Frame(message, round), message.from, null, 4)
                }
            }
        }
    }

    fun run() {
        while (events.isNotEmpty()) {
            val next = events.minBy { it.time } // insertion order breaks ties
            events.remove(next)
            now = next.time
            next.action()
        }
    }

    private fun forward(frame: Frame, node: Char, ingress: Char?, left: Int) {
        val msg = frame.message
        val start = starts.getValue(msg)
        if (now >= start + 600000 || !seen.add(node to frame)) return
        if (reuse && !frame.ack && ingress != null) reverse[node to msg] = ingress
        if (node == frame.destination) {
            if (frame.ack) {
                if (msg !in metrics.receipts) {
                    metrics.receipts[msg] = now - start
                    if (reuse) hints[msg.from to msg.to] = requireNotNull(ingress) to (now + 60000)
                }
            } else {
                if (msg !in metrics.commits) metrics.commits[msg] = 4 - left
                forward(frame.copy(ack = true), node, null, 4)
            }
            return
        }
        if (left == 0 || (node == 'W' && ingress != null)) return
        val peers = neighbours[node].orEmpty().filter { it != ingress }
        val preferred = when {
            frame.destination in peers -> frame.destination
            frame.ack -> reverse[node to msg]
            ingress == null -> hints[node to msg.to]?.takeIf { now < it.second }?.first
            else -> null
        }
        val targets = if (preferred != null && preferred in peers) listOf(preferred) else peers
        for (peer in targets) {
            val write = Write(frame, node, peer, now)
            metrics.transmissions++
            metrics.bytes += frame.bytes
            val wait = delay(write)
            if (wait == null) {
                metrics.drops++
                continue
            }
            require(wait >= 0)
            events += Event(now + wait) {
                if (peer == frame.destination && !verify(write)) metrics.drops++
                else forward(frame, peer, node, left - 1)
            }
        }
    }
}
