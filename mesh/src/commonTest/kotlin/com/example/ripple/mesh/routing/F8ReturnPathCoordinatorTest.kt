package com.example.ripple.mesh.routing

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class F8ReturnPathCoordinatorTest {

    @Test
    fun forcedAToBToCDeliversDataAndReturnsAckThroughBOverDistractor() {
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val e = testNodeId("E")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")

        val f8Topology = FakeF8Topology(FakeF8Clock(), useF8Hints = true)
        val floodTopology = FakeF8Topology(FakeF8Clock(), useF8Hints = false)
        for (topo in listOf(f8Topology, floodTopology)) {
            topo.connect(a, b)
            topo.connect(b, c)
            topo.connect(a, d)
            topo.connect(c, e) // Distractor link off C so ACK routing requires reverse path.
        }

        f8Topology.sendData(a, c, m1)
        floodTopology.sendData(a, c, m1)

        assertEquals(setOf(a to m1), f8Topology.acceptedMessagesAt(c))
        assertEquals(1, f8Topology.verifiedAcksAt(a).size)
        val f8AckPath = f8Topology.recordedTransmissions
            .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
            .map { it.from to it.to }
        val floodAckPath = floodTopology.recordedTransmissions
            .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
            .map { it.from to it.to }
        assertEquals(listOf(c to b, b to a), f8AckPath)
        assertTrue((c to e) in floodAckPath, "Expected flooding baseline to transmit ACK to distractor E")

        // Second message reuses the route hint A -> B without flooding A -> D.
        f8Topology.clearTransmissions()
        f8Topology.sendData(a, c, m2)

        assertEquals(setOf(a to m1, a to m2), f8Topology.acceptedMessagesAt(c))
        assertEquals(
            listOf(a to b, b to c),
            f8Topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.DATA && it.messageId == m2 }
                .map { it.from to it.to },
        )
    }

    @Test
    fun relayedAckUsesReversePathInsteadOfDistractor() {
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val x = testNodeId("X")
        val m1 = testMessageId("RELAY1")

        val f8Topology = FakeF8Topology(FakeF8Clock(), useF8Hints = true)
        val floodTopology = FakeF8Topology(FakeF8Clock(), useF8Hints = false)
        for (topo in listOf(f8Topology, floodTopology)) {
            topo.connect(a, b)
            topo.connect(b, c)
            topo.connect(c, d)
            topo.connect(c, x) // Distractor link off relay C (not on original A->B->C->D path).
        }

        f8Topology.sendData(a, d, m1)
        floodTopology.sendData(a, d, m1)

        assertEquals(setOf(a to m1), f8Topology.acceptedMessagesAt(d))
        assertEquals(1, f8Topology.verifiedAcksAt(a).size)
        val f8AckPath = f8Topology.recordedTransmissions
            .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
            .map { it.from to it.to }
        val floodAckPath = floodTopology.recordedTransmissions
            .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
            .map { it.from to it.to }
        assertEquals(listOf(d to c, c to b, b to a), f8AckPath)
        assertTrue((c to x) in floodAckPath, "Expected flooding baseline to flood relayed ACK to distractor X")
    }

    @Test
    fun duplicateDataPreservesOriginalIngressNeighbourForReverseAck() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val nA = testNeighbourId("A")
        val nD = testNeighbourId("D")

        val coordinator = createF8ReturnPathCoordinator(
            localNodeId = b,
            bindings = F8IntegrationBindings(
                clock = clock,
                neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
                directPeerLookup = { null },
                pendingSendMatcher = { _, _ -> false },
            ),
        )

        val expiresAt = clock.currentEpochSeconds() + 120L
        assertEquals(
            F8ReversePathRecordResult.RECORDED,
            coordinator.onDataReceived(F8DataObservation(a, c, m1, nA, expiresAt, hopsLeft = 3)),
        )
        clock.advanceSeconds(15L)
        assertEquals(
            F8ReversePathRecordResult.DUPLICATE_PRESERVED,
            coordinator.onDataReceived(F8DataObservation(a, c, m1, nD, expiresAt + 60L, hopsLeft = 2)),
        )

        // Remains valid past 60s until original 120s packet expiry.
        clock.advanceSeconds(45L)
        val hintAt60s = coordinator.lookupAckHint(
            F8AckHintRequest(
                ackSourceId = c,
                ackDestinationId = a,
                messageId = m1,
                remainingHops = 3,
                incomingNeighbour = testNeighbourId("C"),
            )
        )
        assertEquals(F8HintResult.UseHint(nA, F8HintSource.REVERSE_PATH), hintAt60s)

        clock.advanceSeconds(59L)
        assertEquals(
            F8HintResult.UseHint(nA, F8HintSource.REVERSE_PATH),
            coordinator.lookupAckHint(
                F8AckHintRequest(c, a, m1, remainingHops = 3, incomingNeighbour = testNeighbourId("C")),
            ),
        )

        // Expires at original 120s mark, not extended by duplicate.
        clock.advanceSeconds(1L)
        val expiredHint = coordinator.lookupAckHint(
            F8AckHintRequest(
                ackSourceId = c,
                ackDestinationId = a,
                messageId = m1,
                remainingHops = 3,
                incomingNeighbour = testNeighbourId("C"),
            )
        )
        assertEquals(F8HintResult.Fallback(F8FallbackReason.HINT_EXPIRED), expiredHint)
    }

    @Test
    fun onDataReceivedUsesSingleClockSnapshotAtExpiryBoundary() {
        var epochReads = 0
        var monotonicReads = 0
        val baseEpochMillis = 1_700_000_000_000L
        val tickingClock = object : F8Clock {
            override fun monotonicMillis(): Long {
                monotonicReads++
                return 10_000L + monotonicReads
            }

            override fun epochMillis(): Long {
                val read = epochReads++
                // First read is just before expiry; any accidental second read crosses expiry.
                return if (read == 0) baseEpochMillis + 9_999L else baseEpochMillis + 10_000L
            }
        }
        val coordinator = F8ReturnPathCoordinator(
            localNodeId = testNodeId("B"),
            clock = tickingClock,
            neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
            directPeerLookup = { null },
            pendingSendMatcher = { _, _ -> false },
        )
        val expiresAt = (baseEpochMillis / 1_000L) + 10L
        val result = coordinator.onDataReceived(
            F8DataObservation(
                sourceId = testNodeId("A"),
                destinationId = testNodeId("C"),
                messageId = testMessageId("SNAP"),
                incomingNeighbour = testNeighbourId("A"),
                expiresAtEpochSeconds = expiresAt,
                hopsLeft = 3,
            )
        )
        assertEquals(F8ReversePathRecordResult.RECORDED, result)
        assertEquals(1, epochReads)
        assertEquals(1, monotonicReads)

        // Exact expiry boundary reports REJECTED_EXPIRED, never DUPLICATE_PRESERVED.
        val expiredResult = coordinator.onDataReceived(
            F8DataObservation(
                sourceId = testNodeId("A"),
                destinationId = testNodeId("C"),
                messageId = testMessageId("SNAP2"),
                incomingNeighbour = testNeighbourId("A"),
                expiresAtEpochSeconds = expiresAt,
                hopsLeft = 3,
            )
        )
        assertEquals(F8ReversePathRecordResult.REJECTED_EXPIRED, expiredResult)
        assertEquals(2, epochReads)
        assertEquals(2, monotonicReads)
    }

    @Test
    fun unverifiedAndUnrelatedAcksNeverLearnRoutesOrMatchReversePaths() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val e = testNodeId("E")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nB = testNeighbourId("B")
        val nC = testNeighbourId("C")
        val pending = mutableSetOf(F8RetryKey(c, m1))

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
            directPeerLookup = { null },
            pendingSendMatcher = { dst, msg -> F8RetryKey(dst, msg) in pending },
        )

        val expiresAt = clock.currentEpochSeconds() + 300L

        // Unverified ACK for matching message must be rejected.
        assertEquals(
            F8LearnResult.REJECTED_UNVERIFIED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = false)),
        )
        // Unrelated messageId.
        assertEquals(
            F8LearnResult.REJECTED_NOT_MATCHING_PENDING_SEND,
            coordinator.onAckReceived(F8AckObservation(c, a, m2, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        // Wrong ACK sender (destination mismatch against pending send).
        assertEquals(
            F8LearnResult.REJECTED_NOT_MATCHING_PENDING_SEND,
            coordinator.onAckReceived(F8AckObservation(e, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        // Not addressed to local origin.
        assertEquals(
            F8LearnResult.REJECTED_NOT_ORIGIN,
            coordinator.onAckReceived(F8AckObservation(c, e, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NO_HINT),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Reverse-path must not match wrong message or unreversed direction.
        assertEquals(
            F8ReversePathRecordResult.RECORDED,
            coordinator.onDataReceived(F8DataObservation(a, c, m1, nB, expiresAt, hopsLeft = 3)),
        )
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NO_HINT),
            coordinator.lookupAckHint(F8AckHintRequest(c, a, m2, remainingHops = 3, incomingNeighbour = nC)),
        )
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NO_HINT),
            coordinator.lookupAckHint(F8AckHintRequest(a, c, m1, remainingHops = 3, incomingNeighbour = nC)),
        )

        // Valid verified matching ACK teaches the route.
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )
    }

    @Test
    fun routeHintsRespectSixtySecondExpiryAndNeighbourEligibility() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nB = testNeighbourId("B")
        val nD = testNeighbourId("D")
        val statuses = mutableMapOf(nB to F8NeighbourStatus.ELIGIBLE, nD to F8NeighbourStatus.ELIGIBLE)

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { statuses[it] ?: F8NeighbourStatus.DISCONNECTED },
            directPeerLookup = { null },
            pendingSendMatcher = { dst, msg -> dst == c && msg == m1 },
        )

        val expiresAt = clock.currentEpochSeconds() + 300L
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )

        // Congested, stale, and ineligible neighbours are skipped and trigger fallback without erasing hint.
        val fallback = F8FallbackRouter { excluded, _ ->
            statuses.entries
                .filter { (id, s) -> s == F8NeighbourStatus.ELIGIBLE && id !in excluded }
                .map { it.key }
        }

        for ((status, expectedReason) in listOf(
            F8NeighbourStatus.CONGESTED to F8FallbackReason.NEIGHBOUR_CONGESTED,
            F8NeighbourStatus.STALE to F8FallbackReason.NEIGHBOUR_STALE,
            F8NeighbourStatus.INELIGIBLE to F8FallbackReason.NEIGHBOUR_INELIGIBLE,
        )) {
            statuses[nB] = status
            val resolution = coordinator.resolveDataNextHops(
                F8DataHintRequest(c, m2, remainingHops = 4),
                fallback,
            )
            assertEquals(F8NextHopResolution.Fallback(listOf(nD), expectedReason), resolution)
        }

        // Recovery before 60s allows reuse again.
        statuses[nB] = F8NeighbourStatus.ELIGIBLE
        clock.advanceMillis(59_999L)
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Expires at 60s.
        clock.advanceMillis(1L)
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.HINT_EXPIRED),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Disconnected status skips and invalidates cached route.
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, clock.currentEpochSeconds() + 300L, hopsLeft = 2, isVerified = true)),
        )
        statuses[nB] = F8NeighbourStatus.DISCONNECTED
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_DISCONNECTED),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )
        assertEquals(0, coordinator.diagnostics().routeHintCount)
    }

    @Test
    fun onAckReceivedRejectsDisconnectedStaleIneligibleAndLearnsCongested() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nB = testNeighbourId("B")
        val statuses = mutableMapOf(nB to F8NeighbourStatus.DISCONNECTED)

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { statuses[it] ?: F8NeighbourStatus.DISCONNECTED },
            directPeerLookup = { null },
            pendingSendMatcher = { dst, msg -> dst == c && msg == m1 },
        )
        val expiresAt = clock.currentEpochSeconds() + 300L

        assertEquals(
            F8LearnResult.REJECTED_DISCONNECTED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(0, coordinator.diagnostics().routeHintCount)

        statuses[nB] = F8NeighbourStatus.STALE
        assertEquals(
            F8LearnResult.REJECTED_STALE,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(0, coordinator.diagnostics().routeHintCount)

        statuses[nB] = F8NeighbourStatus.INELIGIBLE
        assertEquals(
            F8LearnResult.REJECTED_INELIGIBLE,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(0, coordinator.diagnostics().routeHintCount)

        // Congested ACK is valid and teaches the route, but lookup skips while congested.
        statuses[nB] = F8NeighbourStatus.CONGESTED
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(1, coordinator.diagnostics().routeHintCount)
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NEIGHBOUR_CONGESTED),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        statuses[nB] = F8NeighbourStatus.ELIGIBLE
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )
    }

    @Test
    fun directLinkPreferenceChecksEligibilityAndExclusionsBeforeStopping() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nC = testNeighbourId("C")
        val nB = testNeighbourId("B")
        val nD = testNeighbourId("D")
        val statuses = mutableMapOf(
            nC to F8NeighbourStatus.ELIGIBLE,
            nB to F8NeighbourStatus.ELIGIBLE,
            nD to F8NeighbourStatus.ELIGIBLE,
        )
        var directLink: F8NeighbourId? = nC

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { statuses[it] ?: F8NeighbourStatus.DISCONNECTED },
            directPeerLookup = { dst -> if (dst == c) directLink else null },
            pendingSendMatcher = { dst, msg -> dst == c && msg == m1 },
        )
        val fallback = F8FallbackRouter { excluded, _ ->
            listOf(nD).filter { it !in excluded }
        }
        val expiresAt = clock.currentEpochSeconds() + 300L

        // Usable direct link is preferred.
        assertEquals(
            F8NextHopResolution.Stop(F8FallbackReason.DIRECT_LINK_PREFERRED),
            coordinator.resolveDataNextHops(F8DataHintRequest(c, m2, remainingHops = 4), fallback),
        )

        // Learn alternate route C -> B.
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true)),
        )

        // Excluded direct link falls through to eligible F8 hint B.
        assertEquals(
            F8NextHopResolution.Hinted(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.resolveDataNextHops(
                F8DataHintRequest(c, m2, remainingHops = 4, excludedNeighbours = setOf(nC)),
                fallback,
            ),
        )

        // Congested direct link falls through to eligible F8 hint B.
        statuses[nC] = F8NeighbourStatus.CONGESTED
        assertEquals(
            F8NextHopResolution.Hinted(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.resolveDataNextHops(F8DataHintRequest(c, m2, remainingHops = 4), fallback),
        )

        // Disconnected direct link invalidates hint pointing to it and uses fallback when no other hint exists.
        statuses[nC] = F8NeighbourStatus.DISCONNECTED
        statuses[nB] = F8NeighbourStatus.CONGESTED
        assertEquals(
            F8NextHopResolution.Fallback(listOf(nD), F8FallbackReason.NEIGHBOUR_CONGESTED),
            coordinator.resolveDataNextHops(F8DataHintRequest(c, m2, remainingHops = 4), fallback),
        )

        // Disconnected direct link whose hint points to itself invalidates cache and falls back cleanly.
        statuses[nC] = F8NeighbourStatus.ELIGIBLE
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m1, nC, expiresAt, hopsLeft = 3, isVerified = true)),
        )
        statuses[nC] = F8NeighbourStatus.DISCONNECTED
        assertEquals(
            F8NextHopResolution.Fallback(listOf(nD), F8FallbackReason.NO_HINT),
            coordinator.resolveDataNextHops(F8DataHintRequest(c, m2, remainingHops = 4), fallback),
        )
        assertEquals(0, coordinator.diagnostics().routeHintCount)

        // ACK lookup also skips direct link when it equals incomingNeighbour.
        directLink = nC
        statuses[nC] = F8NeighbourStatus.ELIGIBLE
        statuses[nB] = F8NeighbourStatus.ELIGIBLE
        coordinator.onDataReceived(F8DataObservation(c, a, m2, nB, expiresAt, hopsLeft = 2))
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.REVERSE_PATH),
            coordinator.lookupAckHint(
                F8AckHintRequest(ackSourceId = a, ackDestinationId = c, messageId = m2, remainingHops = 3, incomingNeighbour = nC),
            ),
        )
    }

    @Test
    fun directBypassRouteHintFlagSkipsValidHintAndUsesFallback() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nB = testNeighbourId("B")
        val nD = testNeighbourId("D")

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
            directPeerLookup = { null },
            pendingSendMatcher = { dst, msg -> dst == c && msg == m1 },
        )
        coordinator.onAckReceived(
            F8AckObservation(c, a, m1, nB, clock.currentEpochSeconds() + 300L, hopsLeft = 2, isVerified = true),
        )

        val resolution = coordinator.resolveDataNextHops(
            F8DataHintRequest(c, m2, remainingHops = 4, bypassRouteHint = true),
        ) { _, _ -> listOf(nD) }
        assertEquals(
            F8NextHopResolution.Fallback(listOf(nD), F8FallbackReason.BYPASSED_FOR_RETRY),
            resolution,
        )
    }

    @Test
    fun disconnectedStatusPreventsDeliveryInFakeTopologyEvenWhenLinkRemains() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val a = testNodeId("A")
        val b = testNodeId("B")
        val m1 = testMessageId("DISC1")

        topology.connect(a, b)
        topology.setLinkStatus(a, b, F8NeighbourStatus.DISCONNECTED)
        topology.sendData(a, b, m1)

        assertTrue(topology.acceptedMessagesAt(b).isEmpty())
        assertTrue(topology.recordedTransmissions.isEmpty())
    }

    @Test
    fun receiptTimeoutClearsHintAndBypassesFailedHopOnRetry() {
        val clock = FakeF8Clock()
        val a = testNodeId("A")
        val c = testNodeId("C")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val nB = testNeighbourId("B")
        val nD = testNeighbourId("D")
        val pending = mutableSetOf(F8RetryKey(c, m1), F8RetryKey(c, m2))

        val coordinator = F8ReturnPathCoordinator(
            localNodeId = a,
            clock = clock,
            neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
            directPeerLookup = { null },
            pendingSendMatcher = { dst, msg -> F8RetryKey(dst, msg) in pending },
        )

        val expiresAt = clock.currentEpochSeconds() + 600L
        coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true))
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Timeout on M2 clears C -> B and marks B bypassed for M2.
        coordinator.onReceiptTimeout(c, m2, failedNextHop = nB)
        assertEquals(0, coordinator.diagnostics().routeHintCount)
        assertEquals(1, coordinator.diagnostics().retryBypassCount)

        // Bypass persists past 60s across F10's 15s+30s+60s retries, and across disconnect.
        clock.advanceSeconds(120L)
        coordinator.onNeighbourDisconnected(nB)
        assertEquals(1, coordinator.diagnostics().retryBypassCount)

        // Even if B is re-learned before retry completes, M2 must bypass B.
        coordinator.onAckReceived(F8AckObservation(c, a, m1, nB, expiresAt, hopsLeft = 2, isVerified = true))
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.BYPASSED_FOR_RETRY),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // A late timeout referencing B must NOT clear a newer hint learned via D.
        coordinator.onAckReceived(F8AckObservation(c, a, m1, nD, expiresAt, hopsLeft = 2, isVerified = true))
        coordinator.onReceiptTimeout(c, testMessageId("M_LATE"), failedNextHop = nB)
        assertEquals(
            F8HintResult.UseHint(nD, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Verified ACK for M2 clears M2's bypass entry automatically.
        assertEquals(
            F8LearnResult.LEARNED,
            coordinator.onAckReceived(F8AckObservation(c, a, m2, nD, expiresAt, hopsLeft = 2, isVerified = true)),
        )
        assertEquals(1, coordinator.diagnostics().retryBypassCount)

        // Clearing bypass after terminal outcome cleans up retry state.
        coordinator.clearRetryBypass(c, testMessageId("M_LATE"))
        assertEquals(0, coordinator.diagnostics().retryBypassCount)

        // Null failedNextHop clears hint unconditionally and bypasses all hints for that message until 600s max TTL.
        val m3 = testMessageId("M3")
        coordinator.onReceiptTimeout(c, m3, failedNextHop = null)
        assertEquals(0, coordinator.diagnostics().routeHintCount)
        clock.advanceMillis(599_999L)
        coordinator.onAckReceived(F8AckObservation(c, a, m1, nD, clock.currentEpochSeconds() + 300L, hopsLeft = 2, isVerified = true))
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.BYPASSED_FOR_RETRY),
            coordinator.lookupDataHint(F8DataHintRequest(c, m3, remainingHops = 4)),
        )
        clock.advanceMillis(1L)
        assertEquals(0, coordinator.diagnostics().retryBypassCount)
        assertEquals(
            F8HintResult.UseHint(nD, F8HintSource.LEARNED_ROUTE),
            coordinator.lookupDataHint(F8DataHintRequest(c, m3, remainingHops = 4)),
        )
    }

    @Test
    fun retryBypassTableIsBoundedAt512Entries() {
        val clock = FakeF8Clock()
        val c = testNodeId("C")
        val nB = testNeighbourId("B")
        val coordinator = F8ReturnPathCoordinator(
            localNodeId = testNodeId("A"),
            clock = clock,
            neighbourEligibility = { F8NeighbourStatus.ELIGIBLE },
            directPeerLookup = { null },
            pendingSendMatcher = { _, _ -> false },
        )

        for (i in 0 until 520) {
            coordinator.onReceiptTimeout(c, testMessageId("T$i"), failedNextHop = nB)
        }
        assertEquals(512, coordinator.diagnostics().retryBypassCount)
    }

    @Test
    fun cycleTopologyTerminatesWithinHopBudgetWithSingleCommitAndReverseAck() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val m1 = testMessageId("CYCLE1")

        // Cycle A - B - C - D - A (A not directly linked to C); force B branch ahead of D.
        topology.connect(a, b)
        topology.connect(b, c)
        topology.connect(c, d)
        topology.connect(d, a)
        topology.deliveryPriority = { from, to, _ ->
            if (from == b || to == b) 0 else 1
        }

        topology.sendData(a, c, m1)

        assertEquals(setOf(a to m1), topology.acceptedMessagesAt(c))
        assertEquals(1, topology.verifiedAcksAt(a).size)
        assertEquals(
            listOf(c to b, b to a),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
                .map { it.from to it.to },
        )
        assertTrue(topology.recordedTransmissions.all { it.deliveredHopsLeft in 0 until F8Policy.DEFAULT_MAX_HOPS })
    }

    @Test
    fun diamondTopologyPreservesFirstPathAndReusesLearnedHint() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val m1 = testMessageId("DIA1")
        val m2 = testMessageId("DIA2")

        topology.connect(a, b)
        topology.connect(b, c)
        topology.connect(a, d)
        topology.connect(d, c)

        // Force all hops via B to deliver ahead of hops via D.
        topology.deliveryPriority = { from, to, _ ->
            if (from == b || to == b) 0 else 1
        }

        topology.sendData(a, c, m1)

        assertEquals(setOf(a to m1), topology.acceptedMessagesAt(c))
        assertEquals(1, topology.verifiedAcksAt(a).size)
        assertEquals(
            listOf(c to b, b to a),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.ACK && it.messageId == m1 }
                .map { it.from to it.to },
        )

        // Second message reuses B directly without flooding D.
        topology.clearTransmissions()
        topology.sendData(a, c, m2)

        assertEquals(setOf(a to m1, a to m2), topology.acceptedMessagesAt(c))
        assertEquals(
            listOf(a to b, b to c),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.DATA && it.messageId == m2 }
                .map { it.from to it.to },
        )
    }

    @Test
    fun removingBTriggersFallbackAndRetryThroughADToC() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val m1 = testMessageId("M1")
        val m2 = testMessageId("M2")
        val m3 = testMessageId("M3")

        topology.connect(a, b)
        topology.connect(b, c)
        topology.connect(a, d)
        topology.connect(d, c)

        topology.deliveryPriority = { from, to, _ ->
            if (from == b || to == b) 0 else 1
        }

        // First message teaches A -> B.
        topology.sendData(a, c, m1)
        assertEquals(1, topology.verifiedAcksAt(a).size)
        assertEquals(
            F8HintResult.UseHint(F8NeighbourId(b.toByteArray()), F8HintSource.LEARNED_ROUTE),
            topology.coordinatorOf(a).lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Remove B and simulate receipt timeout for M2; retry must route through A -> D -> C.
        topology.removeNode(b)
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.NO_HINT),
            topology.coordinatorOf(a).lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        topology.triggerReceiptTimeout(a, c, m2, failedNextHop = F8NeighbourId(b.toByteArray()))
        topology.clearTransmissions()
        topology.sendData(a, c, m2)

        assertTrue((a to m2) in topology.acceptedMessagesAt(c))
        assertEquals(
            listOf(a to d, d to c),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.DATA && it.messageId == m2 }
                .map { it.from to it.to },
        )
        assertEquals(
            listOf(c to d, d to a),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.ACK && it.messageId == m2 }
                .map { it.from to it.to },
        )

        // Subsequent message reuses the newly learned D route.
        topology.clearTransmissions()
        topology.sendData(a, c, m3)
        assertEquals(
            F8HintResult.UseHint(F8NeighbourId(d.toByteArray()), F8HintSource.LEARNED_ROUTE),
            topology.coordinatorOf(a).lookupDataHint(F8DataHintRequest(c, m3, remainingHops = 4)),
        )
        assertEquals(
            listOf(a to d, d to c),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.DATA && it.messageId == m3 }
                .map { it.from to it.to },
        )
    }

    @Test
    fun receiptTimeoutWithBStillConnectedBypassesBHintAndUsesAlternatePath() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val m1 = testMessageId("TM1")
        val m2 = testMessageId("TM2")
        val m3 = testMessageId("TM3")
        val nB = F8NeighbourId(b.toByteArray())
        val nD = F8NeighbourId(d.toByteArray())

        topology.connect(a, b)
        topology.connect(b, c)
        topology.connect(a, d)
        topology.connect(d, c)
        topology.deliveryPriority = { from, to, _ ->
            if (from == b || to == b) 0 else 1
        }

        // Learn A -> B via M1.
        topology.sendData(a, c, m1)
        assertEquals(1, topology.verifiedAcksAt(a).size)
        assertEquals(
            F8HintResult.UseHint(nB, F8HintSource.LEARNED_ROUTE),
            topology.coordinatorOf(a).lookupDataHint(F8DataHintRequest(c, m2, remainingHops = 4)),
        )

        // Keep B connected, but silently drop B -> C for M2.
        topology.dropPredicate = { from, to, packet ->
            from == b && to == c && packet.messageId == m2
        }
        topology.clearTransmissions()
        topology.sendData(a, c, m2)

        assertEquals(listOf(a to b, b to c), topology.recordedTransmissions.map { it.from to it.to })
        assertFalse((a to m2) in topology.acceptedMessagesAt(c))
        assertEquals(1, topology.verifiedAcksAt(a).size)

        // Receipt timeout clears C -> B and records bypass while B remains linked.
        topology.triggerReceiptTimeout(a, c, m2, failedNextHop = nB)
        assertEquals(0, topology.coordinatorOf(a).diagnostics().routeHintCount)
        assertEquals(1, topology.coordinatorOf(a).diagnostics().retryBypassCount)

        // Retry M2 succeeds via A -> D -> C and learns D route.
        topology.clearTransmissions()
        topology.sendData(a, c, m2)
        assertTrue((a to m2) in topology.acceptedMessagesAt(c))
        assertEquals(2, topology.verifiedAcksAt(a).size)
        val dataHops = topology.recordedTransmissions
            .filter { it.kind == FakePacketKind.DATA && it.messageId == m2 }
            .map { it.from to it.to }
        assertTrue((a to d) in dataHops && (d to c) in dataHops)
        assertEquals(
            listOf(c to d, d to a),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.ACK && it.messageId == m2 }
                .map { it.from to it.to },
        )
        assertEquals(0, topology.coordinatorOf(a).diagnostics().retryBypassCount)

        // Subsequent message M3 reuses newly learned D route exclusively.
        topology.clearTransmissions()
        topology.sendData(a, c, m3)
        assertEquals(
            F8HintResult.UseHint(nD, F8HintSource.LEARNED_ROUTE),
            topology.coordinatorOf(a).lookupDataHint(F8DataHintRequest(c, m3, remainingHops = 4)),
        )
        assertEquals(
            listOf(a to d, d to c),
            topology.recordedTransmissions
                .filter { it.kind == FakePacketKind.DATA && it.messageId == m3 }
                .map { it.from to it.to },
        )
    }

    @Test
    fun enforcesFourHopBudgetAndNeverAllowsFifthHop() {
        val clock = FakeF8Clock()
        val topology = FakeF8Topology(clock, useF8Hints = true)
        val n0 = testNodeId("N0")
        val n1 = testNodeId("N1")
        val n2 = testNodeId("N2")
        val n3 = testNodeId("N3")
        val n4 = testNodeId("N4")
        val n5 = testNodeId("N5")

        topology.connect(n0, n1)
        topology.connect(n1, n2)
        topology.connect(n2, n3)
        topology.connect(n3, n4)
        topology.connect(n4, n5)

        // 4-hop destination N4 succeeds (last traversal delivers hopsLeft == 0) and receives ACK.
        val m4Hops = testMessageId("H4")
        topology.sendData(n0, n4, m4Hops)
        assertEquals(setOf(n0 to m4Hops), topology.acceptedMessagesAt(n4))
        assertEquals(1, topology.verifiedAcksAt(n0).size)

        // 5-hop destination N5 must never be reached.
        topology.clearTransmissions()
        val m5Hops = testMessageId("H5")
        topology.sendData(n0, n5, m5Hops)
        assertFalse((n0 to m5Hops) in topology.acceptedMessagesAt(n5))
        assertTrue(topology.recordedTransmissions.none { it.to == n5 })
        assertTrue(topology.recordedTransmissions.all { it.deliveredHopsLeft in 0..3 })

        // F8 API itself must refuse to emit hints when remainingHops <= 0 or > 4.
        val coord = topology.coordinatorOf(n0)
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.HOP_BUDGET_EXHAUSTED),
            coord.lookupDataHint(F8DataHintRequest(n4, m5Hops, remainingHops = 0)),
        )
        assertEquals(
            F8HintResult.Fallback(F8FallbackReason.HOP_BUDGET_EXHAUSTED),
            coord.lookupDataHint(F8DataHintRequest(n4, m5Hops, remainingHops = 5)),
        )
        assertEquals(
            F8NextHopResolution.Stop(F8FallbackReason.HOP_BUDGET_EXHAUSTED),
            coord.resolveAckNextHops(
                F8AckHintRequest(n4, n0, m4Hops, remainingHops = 0),
            ) { _, _ -> listOf(testNeighbourId("N1")) },
        )
    }

    @Test
    fun routeReuseReducesTransmissionsComparedToFloodingOnlyOnReferenceTopology() {
        val floodingClock = FakeF8Clock()
        val f8Clock = FakeF8Clock()
        val flooding = FakeF8Topology(floodingClock, useF8Hints = false)
        val f8 = FakeF8Topology(f8Clock, useF8Hints = true)

        val a = testNodeId("A")
        val b = testNodeId("B")
        val c = testNodeId("C")
        val d = testNodeId("D")
        val e = testNodeId("E")
        val f = testNodeId("F")

        for (topo in listOf(flooding, f8)) {
            topo.connect(a, b)
            topo.connect(b, c)
            topo.connect(a, d)
            topo.connect(b, e)
            topo.connect(c, f)
        }

        flooding.sendData(a, c, testMessageId("R1"))
        flooding.sendData(a, c, testMessageId("R2"))

        f8.sendData(a, c, testMessageId("R1"))
        val firstF8Count = f8.recordedTransmissions.size
        f8.sendData(a, c, testMessageId("R2"))
        val secondF8Count = f8.recordedTransmissions.size - firstF8Count

        assertEquals(2, flooding.verifiedAcksAt(a).size)
        assertEquals(2, f8.verifiedAcksAt(a).size)
        assertTrue(
            f8.recordedTransmissions.size < flooding.recordedTransmissions.size,
            "Expected F8 (${f8.recordedTransmissions.size}) < flooding (${flooding.recordedTransmissions.size})",
        )
        assertTrue(
            secondF8Count < firstF8Count,
            "Expected second send with F8 route reuse ($secondF8Count) < first send ($firstF8Count)",
        )
    }
}
