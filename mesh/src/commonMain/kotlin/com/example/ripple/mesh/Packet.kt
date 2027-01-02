package com.example.ripple.mesh

internal const val VERSION = 1
internal const val MAX_LENGTH = 8192
internal const val MAX_PAYLOAD = MAX_LENGTH - 2 - 73
internal const val INITIAL_HOPS = 4

internal enum class Kind(val code: Int) {
    HELLO(1), AUTH(2), PING(3), PONG(4), LEAVE(5), DATA(6), ACK(7)
}

internal sealed interface Packet {
    val kind: Kind

    class Control(override val kind: Kind, val body: ByteArray) : Packet

    class Routed(
        override val kind: Kind,
        val sourceId: ByteArray,
        val destinationId: ByteArray,
        val messageId: ByteArray,
        val attemptId: ByteArray,
        val createdAt: Long,
        val expiresAt: Long,
        val hopsLeft: Int,
        val protectedPayload: ByteArray,
    ) : Packet {
        fun isExpired(nowSeconds: Long) = nowSeconds >= expiresAt
    }
}
