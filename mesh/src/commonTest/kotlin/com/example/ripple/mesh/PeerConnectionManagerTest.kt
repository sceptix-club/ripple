package com.example.ripple.mesh

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

class PeerConnectionManagerTest {
    private class RecordingCallbacks(
        var throwOnLeave: Boolean = false,
    ) : PeerRecoveryCallbacks {
        val leaves = mutableListOf<LinkSessionHandle>()
        val probes = mutableListOf<Pair<LinkSessionHandle, Int>>()
        val removedPeers = mutableListOf<String>()
        val reevaluated = mutableListOf<Pair<String, LinkSessionHandle>>()
        val scheduled = mutableListOf<Triple<String, String, Long>>()
        val stopped = mutableListOf<Triple<String, String, ReconnectStopReason>>()
        val closed = mutableListOf<Pair<LinkSessionHandle, DisconnectReason>>()

        override fun sendLeave(handle: LinkSessionHandle): Boolean {
            leaves.add(handle)
            if (throwOnLeave) {
                throw IllegalStateException("link already gone")
            }
            return true
        }

        override fun sendProbe(handle: LinkSessionHandle, probeId: Int): Boolean {
            probes.add(handle to probeId)
            return true
        }

        override fun onPeerRemoved(peerId: String) {
            removedPeers.add(peerId)
        }

        override fun onReevaluateRoutesAndQueues(peerId: String, handle: LinkSessionHandle) {
            reevaluated.add(peerId to handle)
        }

        override fun onReconnectScheduled(linkKey: String, peerId: String, retryAtMillis: Long) {
            scheduled.add(Triple(linkKey, peerId, retryAtMillis))
        }

        override fun onReconnectStopped(linkKey: String, peerId: String, reason: ReconnectStopReason) {
            stopped.add(Triple(linkKey, peerId, reason))
        }

        override fun onSessionClosed(handle: LinkSessionHandle, reason: DisconnectReason) {
            closed.add(handle to reason)
        }
    }

    @Test
    fun silentLinkLossProbesClosesRemovesPeerAndRestoredSessionIgnoresLateCallbacks() {
        var now = 0L
        val callbacks = RecordingCallbacks()
        val manager = PeerConnectionManager(
            callbacks = callbacks,
            clock = { now },
            jitterProvider = { 1.0 },
        )

        val session1 = manager.openSession(linkKey = "ble-peerA", peerId = "peerA")
        assertFalse(manager.isDirectPeer("peerA"))
        assertTrue(manager.onLinkVerified(session1))
        assertTrue(manager.isDirectPeer("peerA"))
        assertEquals(listOf("peerA" to session1), callbacks.reevaluated)

        // Silent for 20s -> probe 1, 40s -> probe 2, 60s -> probe 3, 80s -> close.
        now = 20_000L
        manager.evaluateIdleProbes()
        now = 40_000L
        manager.evaluateIdleProbes()
        now = 60_000L
        manager.evaluateIdleProbes()
        assertEquals(listOf(session1 to 1, session1 to 2, session1 to 3), callbacks.probes)
        assertTrue(manager.isDirectPeer("peerA"))

        now = 80_000L
        manager.evaluateIdleProbes()
        assertFalse(manager.isDirectPeer("peerA"))
        assertNull(manager.activeSession("ble-peerA"))
        assertEquals(listOf("peerA"), callbacks.removedPeers)
        assertEquals(listOf(session1 to DisconnectReason.IDLE_TIMEOUT), callbacks.closed)
        assertEquals(listOf(Triple("ble-peerA", "peerA", 81_000L)), callbacks.scheduled)

        // Not due yet at 80_999L; due at 81_000L.
        assertTrue(manager.dueReconnects(80_999L).isEmpty())
        val due = manager.dueReconnects(81_000L)
        assertEquals(1, due.size)
        assertEquals("ble-peerA", due.single().linkKey)

        // Restored session starts unverified, must be reverified before becoming direct again.
        now = 81_000L
        val session2 = manager.openSession(linkKey = "ble-peerA", peerId = "peerA")
        assertFalse(manager.isDirectPeer("peerA"))
        assertTrue(manager.onLinkVerified(session2))
        assertTrue(manager.isDirectPeer("peerA"))
        assertEquals(2, callbacks.reevaluated.size)
        assertEquals("peerA" to session2, callbacks.reevaluated.last())

        // Late callbacks belonging to old session1 MUST be ignored; session2 stays connected.
        assertFalse(manager.onInboundActivity(session1))
        assertFalse(manager.onProbeReply(session1, probeId = 3))
        assertFalse(manager.onLinkVerified(session1))
        assertEquals(
            DisconnectOutcome.IgnoredStaleSession,
            manager.onLinkDisconnected(session1, DisconnectReason.GATT_DISCONNECTED),
        )

        assertEquals(session2, manager.activeSession("ble-peerA"))
        assertTrue(manager.isDirectPeer("peerA"))
        assertEquals(1, callbacks.closed.size)
        assertEquals(1, callbacks.removedPeers.size)
    }

    @Test
    fun deliberateDisconnectAndNormalExitSendBestEffortLeaveAndStopReconnects() {
        var now = 0L
        val callbacks = RecordingCallbacks(throwOnLeave = true)
        val manager = PeerConnectionManager(
            callbacks = callbacks,
            clock = { now },
            jitterProvider = { 1.0 },
        )

        val s1 = manager.openSession("ble-1", "peer1")
        assertTrue(manager.onLinkVerified(s1))
        val s2 = manager.openSession("wifi-2", "peer2")
        assertTrue(manager.onLinkVerified(s2))

        // Deliberate disconnect sends best-effort LEAVE (swallows exception) and stops reconnect.
        val outcome = assertIs<DisconnectOutcome.Closed>(manager.disconnectByUser("ble-1"))
        assertTrue(outcome.peerRemoved)
        assertNull(outcome.reconnectAtMillis)
        assertEquals(ReconnectStopReason.USER_DISCONNECT, outcome.reconnectStopReason)
        assertEquals(listOf(s1), callbacks.leaves)
        assertEquals(ReconnectStopReason.USER_DISCONNECT, manager.reconnectStopReason("ble-1"))
        assertTrue(manager.dueReconnects(1_000_000L).isEmpty())

        // Normal exit sends best-effort LEAVE on remaining links and stops reconnects.
        manager.shutdown()
        assertEquals(listOf(s1, s2), callbacks.leaves)
        assertEquals(ReconnectStopReason.USER_DISCONNECT, manager.reconnectStopReason("wifi-2"))
        assertTrue(manager.directPeers().isEmpty())
        assertTrue(manager.dueReconnects(1_000_000L).isEmpty())
    }

    @Test
    fun removesPeerOnlyAfterLastVerifiedLinkCloses() {
        val now = 0L
        val callbacks = RecordingCallbacks()
        val manager = PeerConnectionManager(
            callbacks = callbacks,
            clock = { now },
            jitterProvider = { 1.0 },
        )

        val ble = manager.openSession("ble-peerA", "peerA")
        val wifi = manager.openSession("wifi-peerA", "peerA")
        assertTrue(manager.onLinkVerified(ble))
        assertTrue(manager.onLinkVerified(wifi))
        assertEquals(setOf("peerA"), manager.directPeers())

        // Losing BLE leaves Wi-Fi verified -> peer stays direct.
        val bleClose = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(ble, DisconnectReason.GATT_DISCONNECTED),
        )
        assertFalse(bleClose.peerRemoved)
        assertTrue(manager.isDirectPeer("peerA"))
        assertTrue(callbacks.removedPeers.isEmpty())
        assertEquals(1_000L, bleClose.reconnectAtMillis)

        // Losing Wi-Fi (last verified link) removes peerA.
        val wifiClose = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(wifi, DisconnectReason.SOCKET_CLOSED),
        )
        assertTrue(wifiClose.peerRemoved)
        assertFalse(manager.isDirectPeer("peerA"))
        assertEquals(listOf("peerA"), callbacks.removedPeers)
    }

    @Test
    fun permissionDeniedAndVerificationFailedStopReconnectWhileRadioLossBacksOff() {
        var now = 0L
        val callbacks = RecordingCallbacks()
        val manager = PeerConnectionManager(
            callbacks = callbacks,
            clock = { now },
            jitterProvider = { 1.0 },
        )

        // Permission denied stops reconnect.
        val p1 = manager.openSession("ble-perm", "peerPerm")
        val permOutcome = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(p1, DisconnectReason.PERMISSION_DENIED),
        )
        assertEquals(ReconnectStopReason.PERMISSION_DENIED, permOutcome.reconnectStopReason)
        assertNull(permOutcome.reconnectAtMillis)

        // Verification failure stops reconnect.
        val v1 = manager.openSession("ble-auth", "peerAuth")
        val verifyOutcome = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(v1, DisconnectReason.VERIFICATION_FAILED),
        )
        assertEquals(ReconnectStopReason.VERIFICATION_FAILED, verifyOutcome.reconnectStopReason)
        assertNull(verifyOutcome.reconnectAtMillis)

        // Radio loss backs off exponentially across failed reconnect attempts: 1s -> 2s -> 4s.
        val r1 = manager.openSession("wifi-r", "peerR")
        assertEquals(1_000L, assertIs<DisconnectOutcome.Closed>(manager.onLinkDisconnected(r1, DisconnectReason.RADIO_LOST)).reconnectAtMillis)

        now = 1_000L
        val r2 = manager.openSession("wifi-r", "peerR")
        assertEquals(3_000L, assertIs<DisconnectOutcome.Closed>(manager.onLinkDisconnected(r2, DisconnectReason.SOCKET_CLOSED)).reconnectAtMillis)

        now = 3_000L
        val r3 = manager.openSession("wifi-r", "peerR")
        assertEquals(7_000L, assertIs<DisconnectOutcome.Closed>(manager.onLinkDisconnected(r3, DisconnectReason.GATT_DISCONNECTED)).reconnectAtMillis)

        // Explicit user-initiated reconnect clears stop state on permission-denied link.
        val p2 = manager.openSession("ble-perm", "peerPerm", userInitiated = true)
        assertNull(manager.reconnectStopReason("ble-perm"))
        assertTrue(manager.onLinkVerified(p2))
        assertTrue(manager.isDirectPeer("peerPerm"))
    }

    @Test
    fun nearbyDisconnectAndServiceLossCleanUpImmediatelyBackOffAndIgnoreStaleCallbacks() {
        var now = 0L
        val callbacks = RecordingCallbacks()
        val manager = PeerConnectionManager(
            callbacks = callbacks,
            clock = { now },
            jitterProvider = { 1.0 },
        )

        val primary = manager.openSession("nearby-ep1", "peerN")
        val backup = manager.openSession("nearby-ep2", "peerN")
        assertTrue(manager.onLinkVerified(primary))
        assertTrue(manager.onLinkVerified(backup))

        // First Nearby disconnect closes only ep1; peerN remains direct via ep2 and backoff starts at 1s.
        val ep1Close = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(primary, DisconnectReason.NEARBY_DISCONNECTED),
        )
        assertFalse(ep1Close.peerRemoved)
        assertNull(ep1Close.reconnectStopReason)
        assertEquals(1_000L, ep1Close.reconnectAtMillis)
        assertTrue(manager.isDirectPeer("peerN"))
        assertTrue(callbacks.removedPeers.isEmpty())

        // Service loss on the last verified link removes peerN immediately and schedules retry.
        val ep2Close = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(backup, DisconnectReason.SERVICE_LOST),
        )
        assertTrue(ep2Close.peerRemoved)
        assertNull(ep2Close.reconnectStopReason)
        assertEquals(1_000L, ep2Close.reconnectAtMillis)
        assertFalse(manager.isDirectPeer("peerN"))
        assertEquals(listOf("peerN"), callbacks.removedPeers)

        // Consecutive Nearby disconnect before reverification doubles backoff (1s -> 2s -> 4s).
        now = 1_000L
        val retry1 = manager.openSession("nearby-ep1", "peerN")
        val retry1Close = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(retry1, DisconnectReason.NEARBY_DISCONNECTED),
        )
        assertEquals(3_000L, retry1Close.reconnectAtMillis)

        now = 3_000L
        val retry2 = manager.openSession("nearby-ep1", "peerN")
        val retry2Close = assertIs<DisconnectOutcome.Closed>(
            manager.onLinkDisconnected(retry2, DisconnectReason.SERVICE_LOST),
        )
        assertEquals(7_000L, retry2Close.reconnectAtMillis)

        // Restored session verifies cleanly and late callbacks from obsolete sessions are ignored.
        now = 7_000L
        val restored = manager.openSession("nearby-ep1", "peerN")
        assertTrue(manager.onLinkVerified(restored))
        assertEquals(
            DisconnectOutcome.IgnoredStaleSession,
            manager.onLinkDisconnected(primary, DisconnectReason.NEARBY_DISCONNECTED),
        )
        assertEquals(
            DisconnectOutcome.IgnoredStaleSession,
            manager.onLinkDisconnected(retry2, DisconnectReason.SERVICE_LOST),
        )
        assertEquals(restored, manager.activeSession("nearby-ep1"))
        assertTrue(manager.isDirectPeer("peerN"))
        assertEquals(listOf("peerN"), callbacks.removedPeers)
    }
}
