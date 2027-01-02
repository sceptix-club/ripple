package com.example.ripple.mesh.desktop

import kotlin.test.*

private fun id(n: Int) = DesktopId(ByteArray(16) { n.toByte() })

private data class Incoming(
    val source: DesktopId = id(1),
    val destination: DesktopId = id(3),
    val message: DesktopId = id(10),
    val payload: ByteArray = byteArrayOf(42),
    val expires: Long = 600,
    val ack: Boolean = false,
    val verified: Boolean = true,
)

// Test substitutes for the durable desktop job store and sender outbox.
private class Store : DesktopInbox, ReplyOutbox {
    val jobs = mutableMapOf<RequestKey, ByteArray>()
    val sends = mutableMapOf<DesktopId, Pair<ReplyHeader, ByteArray>>()
    var storageFailed = false

    override fun commit(key: RequestKey, sealedRequest: ByteArray, expiresAt: Long): Acceptance {
        if (storageFailed) return Acceptance.STORAGE_FAILED
        if (key in jobs) return Acceptance.ALREADY_ACCEPTED
        jobs[key] = sealedRequest
        return Acceptance.ACCEPTED
    }

    override fun hasJob(key: RequestKey) = key in jobs

    override fun enqueue(header: ReplyHeader, sealedPart: ByteArray): Boolean {
        if (header.message in sends) return false
        sends[header.message] = header to sealedPart
        return true
    }
}

class DesktopEndpointTest {
    private val store = Store()
    private val request = RequestKey(id(1), id(10))
    private val receipts = mutableListOf<Pair<RequestKey, DesktopId>>()
    private val confirmed = mutableSetOf<DesktopId>()
    private var now = 100L

    // Simulate F10 verification and ACK creation without pretending to authenticate bytes.
    private fun endpoint() = DesktopEndpoint<Incoming>(id(3), store, store, { sink ->
        object : DesktopPackets<Incoming> {
            override fun destination(packet: Incoming) = packet.destination
            override fun isAck(packet: Incoming) = packet.ack

            override fun handleData(packet: Incoming, ingress: DesktopId) {
                if (!packet.verified) return
                val key = RequestKey(packet.source, packet.message)
                when (sink.accept(key, packet.payload, packet.expires)) {
                    Acceptance.ACCEPTED, Acceptance.ALREADY_ACCEPTED -> receipts.add(key to ingress)
                    else -> Unit
                }
            }

            override fun handleAck(packet: Incoming, ingress: DesktopId) {
                val header = store.sends[packet.message]?.first ?: return
                if (packet.source == header.destination && packet.verified && now < header.expiresAt) {
                    confirmed.add(packet.message)
                }
            }
        }
    }, { now })

    @Test fun retryThroughAnotherPhoneAfterRestartReusesJob() {
        val first = endpoint().onVerified(id(2))
        val bytes = byteArrayOf(7)
        first.receive(Incoming(payload = bytes))
        bytes[0] = 0
        first.disconnected()
        val restored = endpoint().onVerified(id(4))
        restored.receive(Incoming())
        assertContentEquals(byteArrayOf(7), store.jobs.getValue(request))
        assertEquals(1, store.jobs.size)
        assertEquals(listOf(request to id(2), request to id(4)), receipts)
        restored.receive(Incoming(source = id(5)))
        assertEquals(2, store.jobs.size)
    }

    @Test fun staleSessionCannotDeliverOrDisconnectReplacement() {
        val pc = endpoint()
        val old = pc.onVerified(id(2))
        val current = pc.onVerified(id(2))
        old.disconnected()
        old.receive(Incoming())
        assertEquals(0, old.desktopCapability)
        assertEquals(4, current.desktopCapability)
        assertTrue(store.jobs.isEmpty())
        current.receive(Incoming())
        current.disconnected()
        current.receive(Incoming())
        assertEquals(1, receipts.size)
    }

    @Test fun noRelayOrReceiptForRejectedTraffic() {
        val link = endpoint().onVerified(id(2))
        link.receive(Incoming(destination = id(4)))
        link.receive(Incoming(source = id(3)))
        link.receive(Incoming(verified = false))
        link.receive(Incoming(expires = now))
        link.receive(Incoming(payload = byteArrayOf()))
        link.receive(Incoming(payload = ByteArray(8118)))
        store.storageFailed = true
        link.receive(Incoming())
        assertTrue(receipts.isEmpty())
        assertTrue(store.jobs.isEmpty())
        assertTrue(store.sends.isEmpty())
    }

    @Test fun independentRepliesAddressOriginalSenderEvenAfterRequestExpires() {
        val pc = endpoint()
        val link = pc.onVerified(id(2))
        link.receive(Incoming())
        link.disconnected()
        now = 800
        val bytes = ByteArray(8117) { 1 }
        assertTrue(pc.sendPart(request, id(11)) {
            assertEquals(ReplyHeader(id(3), id(1), id(11), 800, 1400), it)
            bytes
        })
        bytes[0] = 0
        assertEquals(1.toByte(), store.sends.getValue(id(11)).second.first())
        assertTrue(pc.sendPart(request, id(12)) { byteArrayOf(2) })
        assertFalse(pc.sendPart(request, id(12)) { byteArrayOf(3) })
        assertTrue(confirmed.isEmpty())

        val restored = pc.onVerified(id(4))
        val ack = Incoming(message = id(12), ack = true)
        restored.receive(ack.copy(source = id(4)))
        restored.receive(ack.copy(destination = id(5)))
        restored.receive(ack.copy(verified = false))
        link.receive(ack)
        assertTrue(confirmed.isEmpty())
        restored.receive(ack)
        assertEquals(setOf(id(12)), confirmed)
        restored.receive(ack.copy(message = id(11)))
        assertEquals(setOf(id(11), id(12)), confirmed)
        assertEquals(1, receipts.size)
    }

    @Test fun rejectsUnknownJobsInvalidPartsAndExpiredSealing() {
        val pc = endpoint()
        assertFalse(pc.sendPart(request, id(12)) { fail("unknown job") })
        pc.onVerified(id(2)).receive(Incoming())
        assertFalse(pc.sendPart(request, request.message) { fail("reused ID") })
        assertFalse(pc.sendPart(request, id(12)) { null })
        assertFalse(pc.sendPart(request, id(12)) { ByteArray(0) })
        assertFalse(pc.sendPart(request, id(12)) { ByteArray(8118) })
        assertFalse(pc.sendPart(request, id(12)) {
            now = it.expiresAt
            byteArrayOf(1)
        })
        assertTrue(store.sends.isEmpty())
    }
}
