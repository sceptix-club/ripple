package com.example.ripple.mesh

import kotlin.test.*

class MeshRouterTest {
    private fun id(node: Char) = ByteArray(16) { node.code.toByte() }
    private fun peer(node: Char) = Neighbour(id(node))
    private fun packet(
        destination: Char = 'C',
        source: Char = 'A',
        attempt: Char = '1',
        kind: Kind = Kind.DATA,
    ) = Packet.Routed(
        kind, id(source), id(destination), id('M'), id(attempt),
        100, 700, INITIAL_HOPS, byteArrayOf(42),
    )

    private data class Trace(
        val links: MutableList<String> = mutableListOf(),
        var local: Int = 0,
        var duplicates: Int = 0,
        var exhausted: Int = 0,
    )

    // Each undirected edge represents a verified link. Pass actual F6 frames
    // through a FIFO so both sides of a diamond can be in flight at once.
    private fun simulate(edges: List<String>, packet: Packet.Routed): Trace {
        val nodes = edges.joinToString("").toSet()
        val routers = nodes.associateWith { MeshRouter(id(it)) }
        val peers = nodes.associateWith { peer(it) }
        val queue = ArrayDeque<Triple<Char?, Char, Packet.Routed>>()
        val trace = Trace()
        val origin = nodes.single { id(it).contentEquals(packet.sourceId) }
        queue.add(Triple(null, origin, packet))
        while (queue.isNotEmpty()) {
            val (from, here, incoming) = queue.removeFirst()
            val router = routers.getValue(here)
            val adjacent = edges.filter { here in it }.map { edge ->
                peers.getValue(edge.single { it != here })
            }
            val result = router.route(incoming, 100, adjacent, from?.let { peers.getValue(it) })
            when (result) {
                Route.Local -> {
                    assertContentEquals(packet.destinationId, id(here))
                    assertContentEquals(packet.protectedPayload, incoming.protectedPayload)
                    trace.local++
                }
                Route.Duplicate -> trace.duplicates++
                Route.HopLimit -> trace.exhausted++
                is Route.Forward -> for (write in result.writes) {
                    val next = nodes.single { peers[it] === write.peer }
                    val decoded = PacketCodec.decode(write.frame, true, 100) as Packet.Routed
                    assertEquals(incoming.hopsLeft - 1, decoded.hopsLeft)
                    assertEquals(packet.kind, decoded.kind)
                    trace.links.add("$here$next")
                    router.complete(result.attempt, write, success = true)
                    queue.add(Triple(here, next, decoded))
                }
                else -> fail("Unexpected decision at $here: $result")
            }
        }
        return trace
    }

    @Test fun relayDataAndReturnReceipt() {
        val links = listOf("AB", "BC")
        val data = simulate(links, packet())
        assertEquals(listOf("AB", "BC"), data.links)
        assertEquals(1, data.local)
        val ack = simulate(links, packet('A', 'C', '2', Kind.ACK))
        assertEquals(listOf("CB", "BA"), ack.links)
        assertEquals(1, ack.local)
    }

    @Test fun cycleStopsAndDiamondDeliversOnce() {
        val cycle = simulate(listOf("AB", "BD", "DA", "DE", "EC"), packet())
        assertEquals(1, cycle.local)
        assertEquals(2, cycle.duplicates)
        assertEquals(6, cycle.links.size)
        val diamond = simulate(listOf("AB", "AD", "BC", "DC"), packet())
        assertEquals(listOf("AB", "AD", "BC", "DC"), diamond.links)
        assertEquals(1, diamond.local)
        assertEquals(1, diamond.duplicates)
    }

    @Test fun losingPreferredRelayResumesThroughAnotherNeighbour() {
        val a = MeshRouter(id('A'))
        val b = peer('B')
        val d = peer('D')
        val initial = a.route(packet(), 100, listOf(b, d), hint = b) as Route.Forward
        val failed = initial.writes.single()
        assertSame(b, failed.peer)
        a.complete(initial.attempt, failed, false)
        val retry = a.resume(initial.attempt, 101, listOf(d), hint = b) as Route.Forward
        val alternate = retry.writes.single()
        assertSame(d, alternate.peer)
        assertContentEquals(failed.frame, alternate.frame)
        a.complete(initial.attempt, alternate, true)
        val inbound = PacketCodec.decode(alternate.frame, true, 101) as Packet.Routed
        val relay = MeshRouter(id('D'))
        val onward = relay.route(inbound, 101, listOf(peer('A'), peer('C')), peer('A')) as Route.Forward
        val last = onward.writes.single()
        assertEquals(peer('C').node, last.peer.node)
        relay.complete(onward.attempt, last, true)
        val received = PacketCodec.decode(last.frame, true, 101) as Packet.Routed
        assertEquals(2, received.hopsLeft)
        assertEquals(Route.Local, MeshRouter(id('C')).route(received, 101, listOf(d), d))
    }

    @Test fun fourthHopCanDeliverButFifthIsBlocked() {
        val links = listOf("AB", "BC", "CD", "DE", "EF")
        assertEquals(1, simulate(links, packet('E')).local)
        val tooFar = simulate(links, packet('F'))
        assertEquals(0, tooFar.local)
        assertEquals(1, tooFar.exhausted)
        assertEquals(listOf("AB", "BC", "CD", "DE"), tooFar.links)
    }

    @Test fun directThenHintThenFloodWithOneCopyPerPeer() {
        val router = MeshRouter(id('A'))
        val b = peer('B')
        val c = peer('C')
        val d = peer('D')
        val links = listOf(b, c, d, peer('B'))
        val direct = router.route(packet(), 100, links, hint = b) as Route.Forward
        assertSame(c, direct.writes.single().peer)
        router.complete(direct.attempt, direct.writes.single(), false)
        val relay = router.resume(direct.attempt, 101, listOf(b, d), peer('B')) as Route.Forward
        assertSame(b, relay.writes.single().peer)
        val flood = router.route(packet(attempt = '2'), 102,
            listOf(b, peer('B'), d, Neighbour(id('C'), false)), hint = c) as Route.Forward
        assertEquals(listOf(b, d), flood.writes.map { it.peer })
        assertContentEquals(flood.writes.first().frame, flood.writes.last().frame)
    }

    @Test fun ingressDuplicatesAndPendingWritesAreExcludedOnResume() {
        val router = MeshRouter(id('B'))
        val incoming = PacketCodec.decode(PacketCodec.encode(packet(), 100), true, 100) as Packet.Routed
        val links = "ADEFG".map { peer(it) }
        val first = router.route(incoming, 100, links.take(3), peer('A')) as Route.Forward
        assertEquals(2, first.writes.size)
        assertEquals(Route.Duplicate, router.route(incoming, 101, links, peer('F')))
        router.complete(first.attempt, first.writes.first(), true)
        val next = router.resume(first.attempt, 102, links) as Route.Forward
        assertSame(links.last(), next.writes.single().peer)
        val failed = first.writes.last()
        router.complete(first.attempt, failed, false)
        val retry = router.resume(first.attempt, 103, links) as Route.Forward
        assertSame(failed.peer, retry.writes.single().peer)
        router.complete(first.attempt, failed, true)
        router.complete(first.attempt, retry.writes.single(), false)
        assertEquals(1, (router.resume(first.attempt, 104, links) as Route.Forward).writes.size)
    }

    @Test fun cacheUsesSourceAndAttemptByValue() {
        val router = MeshRouter(id('A'))
        assertIs<Route.Forward>(router.route(packet(), 100, emptyList()))
        assertEquals(Route.Duplicate, router.route(packet(), 100, emptyList(), peer('B')))
        assertIs<Route.Forward>(router.route(packet(source = 'D'), 100, emptyList(), peer('D')))
        assertIs<Route.Forward>(router.route(packet(attempt = '2'), 100, emptyList()))
    }

    @Test fun queuedAndPendingRecordsSurviveEvictionUntilExpiry() {
        val router = MeshRouter(id('A'), capacity = 2)
        fun start(attempt: Char) = router.route(packet(attempt = attempt), 100, emptyList())
        val queued = start('1') as Route.Forward
        router.setQueued(queued.attempt, true)
        val evicted = start('2') as Route.Forward
        val pending = router.route(packet(attempt = '3'), 100, listOf(peer('B'))) as Route.Forward
        assertEquals(Route.Inactive, router.resume(evicted.attempt, 100, emptyList()))
        assertEquals(Route.Duplicate, start('1'))
        assertEquals(Route.Full, start('4'))
        router.setQueued(queued.attempt, false)
        assertIs<Route.Forward>(start('4'))
        assertEquals(Route.Expired, router.resume(pending.attempt, 700, emptyList()))
        assertEquals(Route.Expired, router.route(packet(), 700, emptyList()))
    }
}
