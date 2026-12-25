package com.example.ripple.mesh

import kotlin.test.*

class PacketCodecTest {
    private val ping = byteArrayOf(0, 0, 0, 6, 1, 3, 0, 0, 0, 42)

    private fun routed(
        kind: Kind = Kind.DATA,
        size: Int = 1,
        hops: Int = 4,
        created: Long = 100,
        expires: Long = 700,
    ) = Packet.Routed(
        kind, ByteArray(16) { 1 }, ByteArray(16) { 2 },
        ByteArray(16) { 3 }, ByteArray(16) { 4 },
        created, expires, hops, ByteArray(size) { 42 },
    )

    private fun reject(frame: ByteArray, verified: Boolean = true, now: Long = 100) {
        assertFailsWith<IllegalArgumentException> { PacketCodec.decode(frame, verified, now) }
    }

    @Test fun controlFixtures() {
        assertContentEquals(ping, PacketCodec.encode(Packet.Control(Kind.PING, byteArrayOf(0, 0, 0, 42)), 100))
        for ((kind, size) in listOf(Kind.HELLO to 33, Kind.AUTH to 5, Kind.PING to 4, Kind.PONG to 4, Kind.LEAVE to 0)) {
            val body = ByteArray(size) { it.toByte() }
            val frame = PacketCodec.encode(Packet.Control(kind, body), 100)
            val handshake = kind == Kind.HELLO || kind == Kind.AUTH
            val result = PacketCodec.decode(frame, !handshake, 100) as Packet.Control
            assertEquals(kind, result.kind)
            assertContentEquals(body, result.body)
            if (!handshake) reject(frame, false)
        }
    }

    @Test fun splitAndCombinedReads() {
        for (split in 0..ping.size) {
            val reader = FrameReader()
            val frames = mutableListOf<ByteArray>()
            reader.feed(ping.copyOfRange(0, split)) { frames.add(it) }
            if (split < ping.size) assertTrue(frames.isEmpty())
            reader.feed(ping.copyOfRange(split, ping.size) + ping) { frames.add(it) }
            assertEquals(2, frames.size)
            frames.forEach { assertContentEquals(ping, it) }
        }
    }

    @Test fun invalidHeadersAndSizes() {
        for (size in 0 until ping.size) reject(ping.copyOf(size))
        reject(ping + ping)
        for (prefix in listOf(byteArrayOf(0, 0, 0, 1), byteArrayOf(0, 0, 32, 1), ByteArray(4) { -1 })) {
            assertFailsWith<IllegalArgumentException> { FrameReader().feed(prefix) { fail() } }
        }
        reject(ping.copyOf().also { it[4] = 2 })
        for (kind in listOf(0, 1, 5, 6, 7, 8)) reject(ping.copyOf().also { it[5] = kind.toByte() })
        reject(ping.copyOf(9).also { it[3] = 5 })
    }

    @Test fun routedWireFormat() {
        val expected = byteArrayOf(0, 0, 0, 76, 1, 6) +
            ByteArray(64) { (it / 16 + 1).toByte() } +
            byteArrayOf(0, 0, 0, 100, 0, 0, 2, -68, 3, 42)
        assertContentEquals(expected, PacketCodec.encode(routed(), 100))
        val packet = PacketCodec.decode(expected, true, 100) as Packet.Routed
        assertContentEquals(ByteArray(16) { 1 }, packet.sourceId)
        assertContentEquals(ByteArray(16) { 2 }, packet.destinationId)
        assertContentEquals(ByteArray(16) { 3 }, packet.messageId)
        assertContentEquals(ByteArray(16) { 4 }, packet.attemptId)
        assertEquals(3, packet.hopsLeft)
        assertContentEquals(expected.copyOf().also { it[78] = 2 }, PacketCodec.encode(packet, 101))
        reject(expected, false)
        reject(expected.copyOf(79).also { it[3] = 75 })
        reject(expected.copyOf().also { it[78] = 4 })
    }

    @Test fun maximumPayloadAndLastHop() {
        for (kind in listOf(Kind.DATA, Kind.ACK)) {
            val packet = routed(kind, 8117, 1)
            val bytes = PacketCodec.encode(packet, 100)
            assertEquals(8196, bytes.size)
            val decoded = PacketCodec.decode(bytes, true, 100) as Packet.Routed
            assertEquals(kind, decoded.kind)
            assertEquals(0, decoded.hopsLeft)
            assertContentEquals(packet.protectedPayload, decoded.protectedPayload)
            assertFailsWith<IllegalArgumentException> { PacketCodec.encode(decoded, 100) }
            reject(bytes + 0.toByte(), true)
        }
        for (size in listOf(0, 8118)) {
            assertFailsWith<IllegalArgumentException> { PacketCodec.encode(routed(size = size), 100) }
        }
    }

    @Test fun clockAndLifetimeBoundaries() {
        val frame = PacketCodec.encode(routed(), 40)
        reject(frame, now = 39)
        reject(frame, now = 700)
        reject(frame.copyOf().also { it[77] = -67 })
        reject(frame.copyOf().also { it[75] = 0; it[76] = 0; it[77] = 100 })
        val end = 0xffff_ffffL
        val packet = routed(created = end - 1, expires = end)
        val bytes = PacketCodec.encode(packet, end - 1)
        val result = PacketCodec.decode(bytes, true, end - 1) as Packet.Routed
        assertEquals(end, result.expiresAt)
        assertTrue(result.isExpired(end))
        assertFailsWith<IllegalArgumentException> { PacketCodec.encode(result, end) }
    }
}
