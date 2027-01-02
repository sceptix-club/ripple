package com.example.ripple.mesh

import kotlin.test.*

class PeerLinksTest {
    private fun id(value: Int) = ByteArray(16) { value.toByte() }
    private var clock = 0L
    private var nonce = 1

    // Test-only transcript echo. Real authentication belongs to Identity.
    private val fake = object : LinkIdentity {
        override fun freshNonce() = id(nonce++)
        override fun prove(localHello: ByteArray, remoteHello: ByteArray) = localHello + remoteHello
        override fun verify(localHello: ByteArray, remoteHello: ByteArray, proof: ByteArray) =
            proof.contentEquals(remoteHello + localHello)
    }

    private val links = PeerLinks(id(1), false, fake) { clock }

    private class Port : LinkPort {
        val frames = mutableListOf<ByteArray>()
        override var healthy = true
        var closed = false
        var fail = false
        var delayed = false
        val callbacks = mutableListOf<(Boolean) -> Unit>()
        override fun submit(frame: ByteArray, completed: (Boolean) -> Unit): Boolean {
            frames.add(frame.copyOf())
            if (fail) frame.fill(0)
            if (fail) return false
            if (delayed) callbacks.add(completed) else completed(true)
            return true
        }
        override fun close() { closed = true }
    }

    private fun control(kind: Kind, body: ByteArray) = PacketCodec.encode(Packet.Control(kind, body), 100)

    private fun active(port: Port, transport: TransportKind, initiated: Boolean = true, remoteNonce: Int = 9): PeerLinks.Session {
        val session = links.Session("phone", transport, initiated, port)
        assertTrue(session.connect())
        session.connected()
        val hello = (PacketCodec.decode(port.frames.first(), false, 100) as Packet.Control).body
        assertEquals(0, hello[16].toInt())
        val remote = id(2) + 0.toByte() + id(remoteNonce)
        session.receive(control(Kind.HELLO, remote), 100)
        assertContentEquals(control(Kind.AUTH, hello + remote), port.frames.last())
        session.receive(control(Kind.AUTH, remote + hello), 100)
        return session
    }

    @Test fun bothEndsVerifyBeforeExposingTraffic() {
        val other = PeerLinks(id(2), false, fake) { clock }
        val a = Port()
        val b = Port()
        val first = links.Session("B", TransportKind.NEARBY, true, a)
        val second = other.Session("A", TransportKind.NEARBY, false, b)
        for (session in listOf(first, second)) {
            assertTrue(session.connect())
            session.connected()
        }
        first.receive(b.frames.first(), 100)
        second.receive(a.frames.first(), 100)
        assertTrue(links.neighbours().isEmpty())
        assertTrue(other.neighbours().isEmpty())
        first.receive(b.frames.last(), 100)
        second.receive(a.frames.last(), 100)
        assertEquals(id(2).toHexString(), links.neighbours().single().node)
        assertEquals(id(1).toHexString(), other.neighbours().single().node)
        assertEquals(Kind.PING, second.receive(control(Kind.PING, ByteArray(4)), 100)?.kind)
    }

    @Test fun rejectsInvalidSetupAndIgnoresLateCallbacks() {
        val hello = control(Kind.HELLO, id(2) + 0.toByte() + id(9))
        val auth = control(Kind.AUTH, byteArrayOf(42))
        for (sequence in listOf(listOf(dataFrame()), listOf(hello, auth), listOf(auth), listOf(hello, hello),
            listOf(hello.copyOf().also { it[4] = 2 }), listOf(control(Kind.PING, ByteArray(4))))) {
            val port = Port()
            val session = links.Session("B", TransportKind.NEARBY, true, port)
            assertTrue(session.connect())
            session.connected()
            sequence.forEach { session.receive(it, 100) }
            session.connected()
            assertTrue(port.closed)
            assertEquals(LinkPhase.DISCONNECTED, session.phase)
            assertTrue(links.neighbours().isEmpty())
        }
    }

    @Test fun limitsPendingSessionsAndTimesEachPhaseSeparately() {
        fun session(name: String, transport: TransportKind = TransportKind.NEARBY) = links.Session(name, transport, true, Port())
        val first = session("B")
        assertTrue(first.connect())
        assertFalse(session("B").connect())
        assertFalse(session("B", TransportKind.DIRECT_FALLBACK).connect())
        assertTrue(session("F").connect())
        assertTrue(session("C").connect())
        assertTrue(session("D").connect())
        assertFalse(session("E").connect())
        clock = 29_999
        first.connected()
        clock = 30_000
        links.tick()
        assertEquals(LinkPhase.VERIFYING, first.phase)
        assertTrue(session("C").connect())
        clock = 59_999
        links.tick()
        assertEquals(LinkPhase.DISCONNECTED, first.phase)
    }

    @Test fun lowerInitiatorNonceThenIdWins() {
        val incoming = active(Port(), TransportKind.NEARBY, false, 255)
        val local = active(Port(), TransportKind.NEARBY)
        assertEquals(LinkPhase.DISCONNECTED, incoming.phase)
        val tie = active(Port(), TransportKind.NEARBY, false, 2)
        assertEquals(LinkPhase.DISCONNECTED, tie.phase)
        assertEquals(LinkPhase.ACTIVE, local.phase)
        assertEquals(1, links.neighbours().size)
    }

    private fun data() = Packet.Routed(
        Kind.DATA, id(1), id(2), id(3), id(4), 100, 700, 4, byteArrayOf(42),
    )

    private fun dataFrame() = PacketCodec.encode(data(), 100)

    @Test fun disconnectRetriesFullFrameOnceAndIgnoresLateSuccess() {
        val primary = Port()
        val fallback = Port()
        val session = active(primary, TransportKind.NEARBY)
        active(fallback, TransportKind.DIRECT_FALLBACK)
        assertEquals(1, links.neighbours().size)
        val router = MeshRouter(id(1))
        val plan = router.route(data(), 100, links.neighbours()) as Route.Forward
        val write = plan.writes.single()
        val outcomes = mutableListOf<Boolean>()
        primary.delayed = true
        fallback.delayed = true
        links.send(write) {
            outcomes.add(it)
            router.complete(plan.attempt, write, it)
        }
        assertTrue(outcomes.isEmpty())
        session.disconnect()
        primary.callbacks.single()(true)
        assertTrue(outcomes.isEmpty())
        assertContentEquals(primary.frames.last(), fallback.frames.last())
        val received = PacketCodec.decode(fallback.frames.last(), true, 100) as Packet.Routed
        assertEquals(3, received.hopsLeft)
        assertContentEquals(id(4), received.attemptId)
        fallback.callbacks.single()(true)
        fallback.callbacks.single()(false)
        assertEquals(listOf(true), outcomes)
        assertTrue(links.neighbours().single().writable)
    }

    @Test fun skipsUnhealthyLinksAndHandlesRejectedSubmission() {
        val primary = Port()
        val fallback = Port()
        active(primary, TransportKind.NEARBY)
        active(fallback, TransportKind.DIRECT_FALLBACK)
        val write = Write(links.neighbours().single(), dataFrame())
        val outcomes = mutableListOf<Boolean>()
        primary.healthy = false
        links.send(write) { outcomes.add(it) }
        assertEquals(2, primary.frames.size)
        primary.healthy = true
        primary.fail = true
        links.send(write) { outcomes.add(it) }
        assertContentEquals(dataFrame(), fallback.frames.last())
        fallback.fail = true
        links.send(write) { outcomes.add(it) }
        assertEquals(listOf(true, true, false), outcomes)
    }

    @Test fun reconnectRequiresFreshProofAndOldCallbacksCannotCompleteNewWrites() {
        val port = Port()
        val first = active(port, TransportKind.NEARBY)
        val write = Write(links.neighbours().single(), dataFrame())
        val outcomes = mutableListOf<Boolean>()
        port.delayed = true
        links.send(write) { outcomes.add(it) }
        first.disconnect()
        val next = links.Session("phone", TransportKind.NEARBY, true, Port())
        assertTrue(next.connect())
        next.connected()
        assertTrue(links.neighbours().isEmpty())
        port.callbacks.single()(true)
        assertEquals(listOf(false), outcomes)
        assertNull(next.receive(dataFrame(), 100))
        assertEquals(LinkPhase.DISCONNECTED, next.phase)
    }

    @Test fun requiresTerminalHandshakeSuccess() {
        val port = Port().apply { delayed = true }
        val session = active(port, TransportKind.NEARBY)
        assertEquals(LinkPhase.VERIFYING, session.phase)
        port.callbacks.first()(true)
        port.callbacks.last()(false)
        assertTrue(port.closed)
        assertTrue(links.neighbours().isEmpty())
    }

    @Test fun rejectsConcatenatedAndTruncatedNearbyPayloads() {
        val frame = dataFrame()
        for (payload in listOf(frame + frame, frame.copyOf(frame.size - 1))) {
            val session = active(Port(), TransportKind.NEARBY)
            assertNull(session.receive(payload, 100))
            assertEquals(LinkPhase.ACTIVE, session.phase)
            session.disconnect()
        }
    }

    @Test fun desktopCapabilityAndIngressAreBoundToActiveSession() {
        val port = Port()
        val session = links.Session("temporary", TransportKind.NEARBY, true, port)
        assertTrue(session.connect())
        session.connected()
        val local = (PacketCodec.decode(port.frames.first(), false, 100) as Packet.Control).body
        val remote = id(2) + 4.toByte() + id(9)
        session.receive(control(Kind.HELLO, remote), 100)
        assertFalse(session.offersDesktopService)
        assertNull(session.verifiedNeighbour)
        session.receive(control(Kind.AUTH, remote + local), 100)
        assertTrue(session.offersDesktopService)
        assertEquals(id(2).toHexString(), session.verifiedNeighbour?.node)
        session.disconnect()
        assertFalse(session.offersDesktopService)
        assertNull(session.verifiedNeighbour)
    }

    @Test fun verifiedChainForwardsOneFramePerHopAndSuppressesRepeats() {
        val relay = PeerLinks(id(2), false, fake) { clock }
        val receiver = PeerLinks(id(3), true, fake) { clock }

        fun pair(left: PeerLinks, right: PeerLinks, name: String): Pair<Port, PeerLinks.Session> {
            val out = Port()
            val back = Port()
            val sender = left.Session(name, TransportKind.NEARBY, true, out)
            val target = right.Session(name, TransportKind.NEARBY, false, back)
            assertTrue(sender.connect())
            assertTrue(target.connect())
            sender.connected()
            target.connected()
            sender.receive(back.frames.first(), 100)
            target.receive(out.frames.first(), 100)
            sender.receive(back.frames.last(), 100)
            target.receive(out.frames.last(), 100)
            assertEquals(LinkPhase.ACTIVE, target.phase)
            return out to target
        }

        fun forward(router: MeshRouter, peers: PeerLinks, packet: Packet.Routed, from: Neighbour?) {
            val plan = router.route(packet, 100, peers.neighbours(), from) as Route.Forward
            val write = plan.writes.single()
            peers.send(write) { router.complete(plan.attempt, write, it) }
        }

        val (ab, atB) = pair(links, relay, "AB")
        val (bc, atC) = pair(relay, receiver, "BC")
        val packet = Packet.Routed(Kind.DATA, id(1), id(3), id(5), id(6), 100, 700, 4, byteArrayOf(42))
        forward(MeshRouter(id(1)), links, packet, null)
        val inbound = atB.receive(ab.frames.last(), 100) as Packet.Routed
        forward(MeshRouter(id(2)), relay, inbound, assertNotNull(atB.verifiedNeighbour))
        val delivered = atC.receive(bc.frames.last(), 100) as Packet.Routed
        assertEquals(2, delivered.hopsLeft)
        assertContentEquals(packet.protectedPayload, delivered.protectedPayload)
        val destination = MeshRouter(id(3))
        val ingress = assertNotNull(atC.verifiedNeighbour)
        assertEquals(id(2).toHexString(), ingress.node)
        assertFalse(atC.offersDesktopService)
        assertEquals(Route.Local, destination.route(delivered, 100, receiver.neighbours(), ingress))
        assertEquals(Route.Duplicate, destination.route(delivered, 100, receiver.neighbours(), ingress))
    }
}
