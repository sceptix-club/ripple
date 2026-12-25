package com.example.ripple.mesh

private const val ROUTED_HEADER = 73
private const val UINT_MAX = 0xffff_ffffL

private fun ByteArray.readU32(offset: Int): Long {
    var value = 0L
    for (index in offset until offset + 4) {
        value = (value shl 8) or (this[index].toLong() and 255)
    }
    return value
}

private fun ByteArray.writeU32(offset: Int, value: Long) {
    require(value in 0..UINT_MAX)
    for (index in 0..3) {
        this[offset + index] = (value ushr (24 - index * 8)).toByte()
    }
}

private fun ByteArray.frameLength(): Int {
    val length = readU32(0)
    require(length in 2L..MAX_LENGTH.toLong()) { "Invalid frame length" }
    return length.toInt() + 4
}

private fun validateControl(kind: Kind, size: Int) {
    require(when (kind) {
        Kind.HELLO -> size == 33
        Kind.AUTH -> size in 0..MAX_LENGTH - 2
        Kind.PING, Kind.PONG -> size == 4
        Kind.LEAVE -> size == 0
        Kind.DATA, Kind.ACK -> false
    }) { "Invalid control body" }
}

private fun validateTime(created: Long, expires: Long, now: Long) {
    require(created in 0..UINT_MAX && expires in 0..UINT_MAX)
    require(expires - created in 1L..600L) { "Invalid lifetime" }
    require(created - 60 <= now && now < expires) { "Packet outside time window" }
}

/** Invalid frames and invalid outgoing packets throw IllegalArgumentException. */
internal object PacketCodec {
    fun encode(packet: Packet, nowSeconds: Long): ByteArray {
        val bodySize = when (packet) {
            is Packet.Control -> {
                validateControl(packet.kind, packet.body.size)
                packet.body.size
            }
            is Packet.Routed -> {
                require(packet.kind == Kind.DATA || packet.kind == Kind.ACK)
                require(packet.protectedPayload.size in 1..MAX_PAYLOAD)
                validateTime(packet.createdAt, packet.expiresAt, nowSeconds)
                // The stored budget includes the link we are about to cross.
                require(packet.hopsLeft in 1..INITIAL_HOPS)
                ROUTED_HEADER + packet.protectedPayload.size
            }
        }
        val frame = ByteArray(6 + bodySize)
        frame.writeU32(0, bodySize + 2L)
        frame[4] = VERSION.toByte()
        frame[5] = packet.kind.code.toByte()
        when (packet) {
            is Packet.Control -> packet.body.copyInto(frame, 6)
            is Packet.Routed -> {
                val ids = listOf(packet.sourceId, packet.destinationId, packet.messageId, packet.attemptId)
                ids.forEachIndexed { index, id ->
                    require(id.size == 16)
                    id.copyInto(frame, 6 + index * 16)
                }
                frame.writeU32(70, packet.createdAt)
                frame.writeU32(74, packet.expiresAt)
                frame[78] = (packet.hopsLeft - 1).toByte()
                packet.protectedPayload.copyInto(frame, 79)
            }
        }
        return frame
    }

    /** Decode exactly one complete frame, including its four-byte prefix. */
    fun decode(frame: ByteArray, verified: Boolean, nowSeconds: Long): Packet {
        require(frame.size >= 4 && frame.frameLength() == frame.size)
        require(frame[4].toInt() == VERSION)
        val kind = requireNotNull(Kind.entries.find { it.code == frame[5].toInt() })
        require(verified || kind == Kind.HELLO || kind == Kind.AUTH)
        if (kind != Kind.DATA && kind != Kind.ACK) {
            validateControl(kind, frame.size - 6)
            return Packet.Control(kind, frame.copyOfRange(6, frame.size))
        }
        require(frame.size > 6 + ROUTED_HEADER)
        val created = frame.readU32(70)
        val expires = frame.readU32(74)
        validateTime(created, expires, nowSeconds)
        val hops = frame[78].toInt()
        require(hops in 0 until INITIAL_HOPS)
        return Packet.Routed(
            kind, frame.copyOfRange(6, 22), frame.copyOfRange(22, 38),
            frame.copyOfRange(38, 54), frame.copyOfRange(54, 70),
            created, expires, hops, frame.copyOfRange(79, frame.size),
        )
    }
}

/** One reader per TCP link. Discard the reader on a framing error or disconnect. */
internal class FrameReader {
    private var buffer = ByteArray(4)
    private var used = 0

    fun feed(chunk: ByteArray, onFrame: (ByteArray) -> Unit) {
        var offset = 0
        while (offset < chunk.size) {
            val count = minOf(buffer.size - used, chunk.size - offset)
            chunk.copyInto(buffer, used, offset, offset + count)
            used += count
            offset += count
            if (used != buffer.size) continue
            if (used == 4) {
                buffer = buffer.copyOf(buffer.frameLength())
            } else {
                val complete = buffer
                buffer = ByteArray(4)
                used = 0
                onFrame(complete)
            }
        }
    }
}
