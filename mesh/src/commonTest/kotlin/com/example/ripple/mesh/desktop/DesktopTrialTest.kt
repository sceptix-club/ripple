package com.example.ripple.mesh.desktop

import kotlin.test.*

// Fixed v1 PING/PONG probes for the authenticated phone/helper byte trial.
internal fun probe(reply: Boolean, session: Int): ByteArray = byteArrayOf(
    0, 0, 0, 6, 1, if (reply) 4 else 3,
    (session ushr 24).toByte(), (session ushr 16).toByte(),
    (session ushr 8).toByte(), session.toByte()
)

class DesktopTrialTest {
    @Test fun syntheticVectors() {
        val ping = probe(false, 0x01020304)
        val pong = probe(true, 0x01020304)
        assertContentEquals(byteArrayOf(0,0,0,6,1,3,1,2,3,4), ping)
        assertContentEquals(byteArrayOf(0,0,0,6,1,4,1,2,3,4), pong)
        assertFalse(probe(true, 0x01020305).contentEquals(pong))
    }

    @Test fun matchesOnlyCurrentSessionAndDirection() {
        val trial = ProbeTrial()
        trial.begin(1, 42)
        assertFalse(trial.receive(1, probe(false, 42)))
        assertFalse(trial.receive(1, probe(true, 43)))
        assertTrue(trial.receive(1, probe(true, 42)))
        assertFalse(trial.receive(1, probe(true, 42)))
    }

    @Test fun reconnectRejectsStaleAndMalformedReplies() {
        val trial = ProbeTrial()
        trial.begin(1, 42)
        trial.disconnect(1)
        assertFalse(trial.receive(1, probe(true, 42)))
        trial.begin(2, 43)
        trial.disconnect(1)
        val reply = probe(true, 43)
        assertFalse(trial.receive(1, reply))
        assertFalse(trial.receive(2, probe(true, 42)))
        assertFalse(trial.receive(2, reply.copyOf(9)))
        assertFalse(trial.receive(2, reply + reply))
        assertTrue(trial.receive(2, reply))
    }
}

// Drive from an authenticated test link. One outstanding probe per trial.
internal class ProbeTrial {
    private var activeSession: Long? = null
    private var expected = byteArrayOf()

    fun begin(session: Long, id: Int): ByteArray {
        activeSession = session
        expected = probe(true, id)
        return probe(false, id)
    }

    fun disconnect(session: Long) {
        if (session == activeSession) activeSession = null
    }

    fun receive(session: Long, payload: ByteArray): Boolean {
        if (session != activeSession || !expected.contentEquals(payload)) return false
        activeSession = null
        return true
    }
}
