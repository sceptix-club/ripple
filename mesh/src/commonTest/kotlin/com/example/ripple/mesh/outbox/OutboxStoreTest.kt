package com.example.ripple.mesh.outbox

import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

class OutboxStoreTest {

    private val baseEpochSeconds = 1_700_000_000L
    private val baseEpochMillis = baseEpochSeconds * 1_000L

    private fun nodeId(label: String): OutboxNodeId = OutboxNodeId(padded16(label, 0x01))
    private fun messageId(label: String): OutboxMessageId = OutboxMessageId(padded16(label, 0x02))

    private fun padded16(label: String, tag: Byte): ByteArray {
        val out = ByteArray(16)
        out[0] = tag
        val encoded = label.encodeToByteArray()
        encoded.copyInto(out, destinationOffset = 1, startIndex = 0, endIndex = minOf(encoded.size, 15))
        return out
    }

    private fun request(
        msg: String,
        src: String = "A",
        dst: String = "C",
        size: Int = 64,
        createdAt: Long = baseEpochSeconds,
        expiresAt: Long = baseEpochSeconds + 600L,
        firstAttemptAt: Long = baseEpochMillis,
    ): OutboxEnqueueRequest = OutboxEnqueueRequest(
        key = OutboxKey(nodeId(src), nodeId(dst), messageId(msg)),
        envelopeBytes = ByteArray(size) { (it % 127).toByte() },
        createdAtEpochSeconds = createdAt,
        expiresAtEpochSeconds = expiresAt,
        firstAttemptAtEpochMillis = firstAttemptAt,
    )

    @Test
    fun idsAndEnvelopesCopyDefensivelyAndCompareByValue() {
        val rawNode = ByteArray(16) { it.toByte() }
        val rawMsg = ByteArray(16) { (it + 10).toByte() }
        val n1 = OutboxNodeId(rawNode)
        val n2 = OutboxNodeId(rawNode.copyOf())
        rawNode[0] = 0x7F
        val returnedNode = n1.toByteArray()
        returnedNode[1] = 0x7E
        assertEquals(n1, n2)
        assertEquals(0.toByte(), n1.toByteArray()[0])
        assertEquals(1.toByte(), n1.toByteArray()[1])
        assertNotEquals(n1, OutboxNodeId(ByteArray(16) { 0x55 }))

        val m1 = OutboxMessageId(rawMsg)
        rawMsg[0] = 0x7F
        assertEquals(10.toByte(), m1.toByteArray()[0])

        assertFailsWith<IllegalArgumentException> { OutboxNodeId(ByteArray(0)) }
        assertFailsWith<IllegalArgumentException> { OutboxMessageId(ByteArray(0)) }

        val store = FakeOutboxStore()
        val payload = byteArrayOf(1, 2, 3, 4)
        val key = OutboxKey(n1, nodeId("DST"), m1)
        val req = OutboxEnqueueRequest(key, payload, baseEpochSeconds, baseEpochSeconds + 60L, baseEpochMillis)
        payload[0] = 99
        val enqueued = assertIs<OutboxEnqueueResult.Enqueued>(store.enqueue(req, baseEpochMillis))
        val retrieved = enqueued.entry.envelopeBytes()
        retrieved[1] = 88
        assertContentEquals(byteArrayOf(1, 2, 3, 4), store.getActive(key)!!.envelopeBytes())
    }

    @Test
    fun duplicateEnqueueIsIdempotentForActiveAndTerminalEntries() {
        val store = FakeOutboxStore()
        val req1 = request("M1", size = 32)
        val enqueued = assertIs<OutboxEnqueueResult.Enqueued>(store.enqueue(req1, baseEpochMillis))

        val reqDup = OutboxEnqueueRequest(
            key = req1.key,
            envelopeBytes = ByteArray(100) { 0x42 },
            createdAtEpochSeconds = baseEpochSeconds + 5L,
            expiresAtEpochSeconds = baseEpochSeconds + 500L,
            firstAttemptAtEpochMillis = baseEpochMillis + 50_000L,
        )
        val dup = assertIs<OutboxEnqueueResult.Duplicate>(store.enqueue(reqDup, baseEpochMillis + 5_000L))
        assertEquals(enqueued.entry, dup.existing)
        assertEquals(OutboxUsage(entryCount = 1, totalBytes = 32L), store.usage())

        assertIs<OutboxTerminalResult.Transitioned>(store.markDelivered(req1.key, baseEpochMillis + 10_000L))
        val afterTerminal = assertIs<OutboxEnqueueResult.AlreadyTerminal>(store.enqueue(reqDup, baseEpochMillis + 11_000L))
        assertEquals(OutboxState.DELIVERED, afterTerminal.record.state)
        assertEquals(OutboxUsage(entryCount = 0, totalBytes = 0L), store.usage())
    }

    @Test
    fun expiredDuplicateEnqueueSettlesOnlyDuplicateWithoutPurgingUnrelatedEntries() {
        val store = FakeOutboxStore()
        val expNoWrite = request("EXP0", size = 20, expiresAt = baseEpochSeconds + 10L)
        val expAfterWrite = request("EXP1", size = 30, expiresAt = baseEpochSeconds + 10L)
        val unrelatedExp = request("UNRELATED", size = 40, expiresAt = baseEpochSeconds + 10L)

        store.enqueue(expNoWrite, baseEpochMillis)
        store.enqueue(expAfterWrite, baseEpochMillis)
        store.enqueue(unrelatedExp, baseEpochMillis)

        // Claim and record one attempt on EXP1.
        val claims = store.claimDue(baseEpochMillis, limit = 3)
        val exp1Claim = claims.single { it.key == expAfterWrite.key }.claim!!.claimId
        assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(expAfterWrite.key, exp1Claim, baseEpochMillis + 15_000L, baseEpochMillis + 100L),
        )

        // Invalid request at +10s must not purge any entry.
        assertIs<OutboxEnqueueResult.OversizedEnvelope>(
            store.enqueue(request("BIG", size = 8_118), baseEpochMillis + 10_000L),
        )
        assertEquals(3, store.usage().entryCount)

        // Duplicate enqueue of EXP0 settles EXP0 as EXPIRED and leaves UNRELATED untouched.
        val dupExp0 = assertIs<OutboxEnqueueResult.AlreadyTerminal>(
            store.enqueue(expNoWrite, baseEpochMillis + 10_000L),
        )
        assertEquals(OutboxState.EXPIRED, dupExp0.record.state)
        assertNull(store.getActive(expNoWrite.key))
        assertEquals(2, store.usage().entryCount)

        // Duplicate enqueue of EXP1 settles EXP1 as UNCONFIRMED and leaves UNRELATED untouched.
        val dupExp1 = assertIs<OutboxEnqueueResult.AlreadyTerminal>(
            store.enqueue(expAfterWrite, baseEpochMillis + 10_000L),
        )
        assertEquals(OutboxState.UNCONFIRMED, dupExp1.record.state)
        assertEquals(1, dupExp1.record.attemptCount)
        assertNull(store.getActive(expAfterWrite.key))
        assertEquals(OutboxUsage(entryCount = 1, totalBytes = 40L), store.usage())
        assertEquals(unrelatedExp.key, store.getActive(unrelatedExp.key)!!.key)
    }

    @Test
    fun enforces200EntryLimitAndPurgesExpiredBeforeEnqueue() {
        val store = FakeOutboxStore()
        // First entry expires early at +10s.
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(request("M0", size = 10, expiresAt = baseEpochSeconds + 10L), baseEpochMillis),
        )
        for (i in 1 until 200) {
            assertIs<OutboxEnqueueResult.Enqueued>(
                store.enqueue(request("M$i", size = 10, expiresAt = baseEpochSeconds + 600L), baseEpochMillis),
            )
        }
        assertEquals(OutboxUsage(entryCount = 200, totalBytes = 2_000L), store.usage())

        val overflow = assertIs<OutboxEnqueueResult.QueueFull>(
            store.enqueue(request("M200", size = 10), baseEpochMillis + 9_999L),
        )
        assertEquals(200, overflow.currentEntries)
        assertEquals(2_000L, overflow.currentBytes)
        assertEquals(10, overflow.requiredBytes)
        assertEquals(200, overflow.maxEntries)

        // Advance to M0's expiry; enqueue purges M0 first and succeeds.
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(request("M200", size = 10), baseEpochMillis + 10_000L),
        )
        assertEquals(OutboxState.EXPIRED, store.getTerminal(request("M0").key)!!.state)
        assertEquals(OutboxUsage(entryCount = 200, totalBytes = 2_000L), store.usage())
    }

    @Test
    fun enforcesOneMiBByteLimitAndPurgesExpiredBeforeEnqueue() {
        val store = FakeOutboxStore()
        // 129 entries * 8,117 = 1,047,093 bytes; leaves 1,483 bytes free inside 1 MiB (1,048,576).
        for (i in 0 until 129) {
            val expiry = if (i == 0) baseEpochSeconds + 15L else baseEpochSeconds + 600L
            assertIs<OutboxEnqueueResult.Enqueued>(
                store.enqueue(request("B$i", size = 8_117, expiresAt = expiry), baseEpochMillis),
            )
        }
        val usageBefore = store.usage()
        assertEquals(129, usageBefore.entryCount)
        assertEquals(1_047_093L, usageBefore.totalBytes)

        val full = assertIs<OutboxEnqueueResult.QueueFull>(
            store.enqueue(request("OVER", size = 1_484), baseEpochMillis),
        )
        assertEquals(1_048_576L, full.maxTotalBytes)
        assertEquals(1_484, full.requiredBytes)

        // Exact remaining space fits cleanly.
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(request("EXACT", size = 1_483), baseEpochMillis),
        )
        assertEquals(OutboxUsage(entryCount = 130, totalBytes = 1_048_576L), store.usage())

        // After B0 expires, purging frees 8,117 bytes for a new full-size envelope.
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(request("AFTER_PURGE", size = 8_117), baseEpochMillis + 15_000L),
        )
        assertEquals(OutboxState.EXPIRED, store.getTerminal(request("B0").key)!!.state)
        assertEquals(OutboxUsage(entryCount = 130, totalBytes = 1_048_576L), store.usage())
    }

    @Test
    fun rejectsOversizedEmptyInvalidLifetimeAndExpiredEnvelopes() {
        val store = FakeOutboxStore()

        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(request("MAX", size = 8_117), baseEpochMillis),
        )
        val oversized = assertIs<OutboxEnqueueResult.OversizedEnvelope>(
            store.enqueue(request("TOO_BIG", size = 8_118), baseEpochMillis),
        )
        assertEquals(8_118, oversized.actualBytes)
        assertEquals(8_117, oversized.maxBytes)

        val empty = assertIs<OutboxEnqueueResult.InvalidEnvelope>(
            store.enqueue(request("EMPTY", size = 0), baseEpochMillis),
        )
        assertEquals(OutboxInvalidReason.EMPTY_ENVELOPE, empty.reason)

        val inverted = assertIs<OutboxEnqueueResult.InvalidEnvelope>(
            store.enqueue(
                request("BAD_TIME", createdAt = baseEpochSeconds + 10L, expiresAt = baseEpochSeconds + 10L),
                baseEpochMillis,
            ),
        )
        assertEquals(OutboxInvalidReason.INVALID_LIFETIME, inverted.reason)

        assertIs<OutboxEnqueueResult.Expired>(
            store.enqueue(
                request("EXPIRED", createdAt = baseEpochSeconds, expiresAt = baseEpochSeconds + 5L),
                baseEpochMillis + 5_000L,
            ),
        )

        // Lifetime boundaries: 1s and 600s accepted; 601s and overflow rejected.
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(
                request("LIFE_1", size = 10, createdAt = baseEpochSeconds, expiresAt = baseEpochSeconds + 1L),
                baseEpochMillis,
            ),
        )
        assertIs<OutboxEnqueueResult.Enqueued>(
            store.enqueue(
                request("LIFE_600", size = 10, createdAt = baseEpochSeconds, expiresAt = baseEpochSeconds + 600L),
                baseEpochMillis,
            ),
        )
        val tooLong = assertIs<OutboxEnqueueResult.InvalidEnvelope>(
            store.enqueue(
                request("LIFE_601", size = 10, createdAt = baseEpochSeconds, expiresAt = baseEpochSeconds + 601L),
                baseEpochMillis,
            ),
        )
        assertEquals(OutboxInvalidReason.INVALID_LIFETIME, tooLong.reason)
        assertIs<OutboxEnqueueResult.InvalidEnvelope>(
            store.enqueue(
                request("LIFE_OVERFLOW", size = 10, createdAt = Long.MIN_VALUE, expiresAt = Long.MAX_VALUE),
                baseEpochMillis,
            ),
        )
        assertEquals(OutboxUsage(entryCount = 3, totalBytes = 8_137L), store.usage())
    }

    @Test
    fun claimsDueEntriesDeterministicallyAndPersistsAttemptAndRelease() {
        val store = FakeOutboxStore()

        val early = request("EARLY", firstAttemptAt = baseEpochMillis + 1_000L, expiresAt = baseEpochSeconds + 200L)
        val tieLateDeadline = request("TIE_LATE", firstAttemptAt = baseEpochMillis + 1_000L, expiresAt = baseEpochSeconds + 300L)
        val future = request("FUTURE", firstAttemptAt = baseEpochMillis + 50_000L, expiresAt = baseEpochSeconds + 600L)
        val expiring = request("EXPIRING", firstAttemptAt = baseEpochMillis, expiresAt = baseEpochSeconds + 1L)

        store.enqueue(tieLateDeadline, baseEpochMillis)
        store.enqueue(future, baseEpochMillis)
        store.enqueue(expiring, baseEpochMillis)
        store.enqueue(early, baseEpochMillis)

        // Zero and negative limit handling.
        assertTrue(store.claimDue(baseEpochMillis + 1_000L, limit = 0).isEmpty())
        assertFailsWith<IllegalArgumentException> {
            store.claimDue(baseEpochMillis + 1_000L, limit = -1)
        }

        // At +1_000ms, EXPIRING is settled as EXPIRED and never claimed; EARLY beats TIE_LATE on deadline.
        val firstClaim = store.claimDue(baseEpochMillis + 1_000L, limit = 1)
        assertEquals(listOf(early.key), firstClaim.map { it.key })
        val earlyClaimId = firstClaim.single().claim!!.claimId
        assertEquals("1:1", earlyClaimId)
        assertEquals(OutboxState.EXPIRED, store.getTerminal(expiring.key)!!.state)

        // Already-claimed EARLY is not claimed again.
        val secondClaim = store.claimDue(baseEpochMillis + 1_000L, limit = 5)
        assertEquals(listOf(tieLateDeadline.key), secondClaim.map { it.key })
        val tieClaimId = secondClaim.single().claim!!.claimId
        assertEquals("1:2", tieClaimId)

        // Wrong claimId cannot record attempt or release.
        assertIs<OutboxAttemptResult.ClaimMismatch>(
            store.recordAttempt(early.key, "wrong", baseEpochMillis + 16_000L, baseEpochMillis + 1_100L),
        )
        assertIs<OutboxReleaseResult.ClaimMismatch>(
            store.releaseClaim(early.key, "wrong"),
        )

        // Past retry timestamp is rejected without mutating state, attempts, or claim.
        val invalidRetry = assertIs<OutboxAttemptResult.InvalidRetryTime>(
            store.recordAttempt(early.key, earlyClaimId, baseEpochMillis + 1_099L, baseEpochMillis + 1_100L),
        )
        assertEquals(baseEpochMillis + 1_099L, invalidRetry.nextRetryAtEpochMillis)
        assertEquals(earlyClaimId, store.getActive(early.key)!!.claim!!.claimId)
        assertEquals(0, store.getActive(early.key)!!.attemptCount)

        // Record completed write on EARLY: increments attemptCount, transitions to AWAITING_ACK, keeps deadline.
        val attempted = assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(early.key, earlyClaimId, baseEpochMillis + 16_000L, baseEpochMillis + 1_100L),
        )
        assertEquals(1, attempted.entry.attemptCount)
        assertEquals(OutboxState.AWAITING_ACK, attempted.entry.state)
        assertEquals(early.expiresAtEpochSeconds, attempted.entry.expiresAtEpochSeconds)
        assertEquals(baseEpochMillis + 16_000L, attempted.entry.nextRetryAtEpochMillis)
        assertNull(attempted.entry.claim)

        // Release TIE_LATE without writing: attemptCount stays 0 and state stays QUEUED.
        val released = assertIs<OutboxReleaseResult.Released>(
            store.releaseClaim(tieLateDeadline.key, tieClaimId, nextRetryAtEpochMillis = baseEpochMillis + 20_000L),
        )
        assertEquals(0, released.entry.attemptCount)
        assertEquals(OutboxState.QUEUED, released.entry.state)
        assertEquals(tieLateDeadline.expiresAtEpochSeconds, released.entry.expiresAtEpochSeconds)
        assertNull(released.entry.claim)

        // Missing and terminal keys on recordAttempt and releaseClaim.
        val missingKey = request("MISSING").key
        assertIs<OutboxAttemptResult.NotFound>(
            store.recordAttempt(missingKey, "1:9", baseEpochMillis + 2_000L, baseEpochMillis + 1_200L),
        )
        assertIs<OutboxReleaseResult.NotFound>(store.releaseClaim(missingKey, "1:9"))
        assertIs<OutboxAttemptResult.AlreadyTerminal>(
            store.recordAttempt(expiring.key, "1:9", baseEpochMillis + 2_000L, baseEpochMillis + 1_200L),
        )
        assertIs<OutboxReleaseResult.AlreadyTerminal>(store.releaseClaim(expiring.key, "1:9"))
    }

    @Test
    fun claimDueIsAllOrNothingOnFailureAndRejectsDuplicateClaimIds() {
        var calls = 0
        val failingStore = FakeOutboxStore(
            claimIdFactory = { gen, seq ->
                calls++
                if (calls == 2) throw IllegalStateException("claim generator failure")
                "$gen:$seq"
            },
        )
        val m1 = request("F1")
        val m2 = request("F2")
        failingStore.enqueue(m1, baseEpochMillis)
        failingStore.enqueue(m2, baseEpochMillis)

        assertFailsWith<IllegalStateException> {
            failingStore.claimDue(baseEpochMillis, limit = 2)
        }
        assertNull(failingStore.getActive(m1.key)!!.claim)
        assertNull(failingStore.getActive(m2.key)!!.claim)

        // Duplicate claim ID within a single batch rolls back all mutations.
        val dupBatchStore = FakeOutboxStore(claimIdFactory = { _, _ -> "same-id" })
        dupBatchStore.enqueue(m1, baseEpochMillis)
        dupBatchStore.enqueue(m2, baseEpochMillis)
        assertFailsWith<IllegalStateException> {
            dupBatchStore.claimDue(baseEpochMillis, limit = 2)
        }
        assertNull(dupBatchStore.getActive(m1.key)!!.claim)
        assertNull(dupBatchStore.getActive(m2.key)!!.claim)

        // Duplicate against an already-active claim rolls back without mutating new entry.
        val dupActiveStore = FakeOutboxStore(claimIdFactory = { _, _ -> "constant-id" })
        dupActiveStore.enqueue(m1, baseEpochMillis)
        dupActiveStore.enqueue(m2, baseEpochMillis)
        assertEquals(1, dupActiveStore.claimDue(baseEpochMillis, limit = 1).size)
        assertFailsWith<IllegalStateException> {
            dupActiveStore.claimDue(baseEpochMillis, limit = 1)
        }
        assertEquals("constant-id", dupActiveStore.getActive(m1.key)!!.claim!!.claimId)
        assertNull(dupActiveStore.getActive(m2.key)!!.claim)
    }

    @Test
    fun restartRecoveryClearsInterruptedClaimsAndPreventsStaleClaimReuse() {
        val store = FakeOutboxStore()

        val untouched = request("UNTOUCHED", size = 100, expiresAt = baseEpochSeconds + 300L)
        val attempted = request("ATTEMPTED", size = 120, expiresAt = baseEpochSeconds + 300L)
        val expireNoWrite = request("EXP_NO_WRITE", size = 80, expiresAt = baseEpochSeconds + 20L)
        val expireAfterWrite = request("EXP_AFTER_WRITE", size = 90, expiresAt = baseEpochSeconds + 20L)

        store.enqueue(untouched, baseEpochMillis)
        store.enqueue(attempted, baseEpochMillis)
        store.enqueue(expireNoWrite, baseEpochMillis)
        store.enqueue(expireAfterWrite, baseEpochMillis)

        // Complete one write on ATTEMPTED and EXP_AFTER_WRITE, then re-claim ATTEMPTED to simulate crash mid-send.
        val initialClaims = store.claimDue(baseEpochMillis, limit = 4)
        val claimByKey = initialClaims.associate { it.key to it.claim!!.claimId }
        assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(attempted.key, claimByKey.getValue(attempted.key), baseEpochMillis + 15_000L, baseEpochMillis + 100L),
        )
        assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(expireAfterWrite.key, claimByKey.getValue(expireAfterWrite.key), baseEpochMillis + 16_000L, baseEpochMillis + 100L),
        )
        val reclaimed = store.claimDue(baseEpochMillis + 15_000L, limit = 1)
        assertEquals(listOf(attempted.key), reclaimed.map { it.key })
        val staleClaimId = reclaimed.single().claim!!.claimId

        // Simulate restart at +20s using snapshot/restore test double.
        val restarted = FakeOutboxStore.restoreFrom(store.snapshot())
        val report = restarted.recoverOnStartup(baseEpochMillis + 20_000L)
        assertEquals(
            OutboxRecoveryReport(
                restoredActiveCount = 2,
                recoveredClaimCount = 2,
                expiredCount = 1,
                unconfirmedCount = 1,
            ),
            report,
        )

        val restoredUntouched = restarted.getActive(untouched.key)!!
        assertNull(restoredUntouched.claim)
        assertEquals(0, restoredUntouched.attemptCount)
        assertEquals(OutboxState.QUEUED, restoredUntouched.state)
        assertEquals(baseEpochSeconds + 300L, restoredUntouched.expiresAtEpochSeconds)

        val restoredAttempted = restarted.getActive(attempted.key)!!
        assertNull(restoredAttempted.claim)
        assertEquals(1, restoredAttempted.attemptCount)
        assertEquals(OutboxState.AWAITING_ACK, restoredAttempted.state)
        assertEquals(baseEpochSeconds + 300L, restoredAttempted.expiresAtEpochSeconds)
        assertEquals(baseEpochMillis + 15_000L, restoredAttempted.nextRetryAtEpochMillis)

        // Re-claiming after recovery assigns a new generation token; stale token must fail both ops.
        val postRecoveryClaims = restarted.claimDue(baseEpochMillis + 20_000L, limit = 2)
        val newAttemptedClaim = postRecoveryClaims.single { it.key == attempted.key }.claim!!.claimId
        assertNotEquals(staleClaimId, newAttemptedClaim)
        assertTrue(newAttemptedClaim.startsWith("2:"))
        assertIs<OutboxAttemptResult.ClaimMismatch>(
            restarted.recordAttempt(attempted.key, staleClaimId, baseEpochMillis + 50_000L, baseEpochMillis + 20_100L),
        )
        assertIs<OutboxReleaseResult.ClaimMismatch>(
            restarted.releaseClaim(attempted.key, staleClaimId),
        )
        assertEquals(newAttemptedClaim, restarted.getActive(attempted.key)!!.claim!!.claimId)

        assertEquals(OutboxState.EXPIRED, restarted.getTerminal(expireNoWrite.key)!!.state)
        assertEquals(OutboxState.UNCONFIRMED, restarted.getTerminal(expireAfterWrite.key)!!.state)
        assertNull(restarted.getActive(expireNoWrite.key))
        assertNull(restarted.getActive(expireAfterWrite.key))
        assertEquals(OutboxUsage(entryCount = 2, totalBytes = 220L), restarted.usage())

        // Even if a buggy factory resets sequence after recovery, bumped generation still prevents reuse.
        val resetSeqStore = FakeOutboxStore(
            claimIdFactory = { gen, _ -> "$gen:1" },
        )
        resetSeqStore.enqueue(untouched, baseEpochMillis)
        val preToken = resetSeqStore.claimDue(baseEpochMillis, limit = 1).single().claim!!.claimId
        resetSeqStore.recoverOnStartup(baseEpochMillis + 1_000L)
        val postToken = resetSeqStore.claimDue(baseEpochMillis + 1_000L, limit = 1).single().claim!!.claimId
        assertNotEquals(preToken, postToken)
        assertIs<OutboxReleaseResult.ClaimMismatch>(resetSeqStore.releaseClaim(untouched.key, preToken))
    }

    @Test
    fun terminalOperationsAtomicallyCommitStateAndRemovePendingBytes() {
        val store = FakeOutboxStore()

        val delivered = request("DEL", size = 500)
        val cancelled = request("CAN", size = 700)
        val lateAttempt = request("LATE", size = 300, expiresAt = baseEpochSeconds + 10L)

        store.enqueue(delivered, baseEpochMillis)
        store.enqueue(cancelled, baseEpochMillis)
        store.enqueue(lateAttempt, baseEpochMillis)
        assertEquals(OutboxUsage(entryCount = 3, totalBytes = 1_500L), store.usage())

        val delRes = assertIs<OutboxTerminalResult.Transitioned>(store.markDelivered(delivered.key, baseEpochMillis + 1_000L))
        assertEquals(OutboxState.DELIVERED, delRes.record.state)
        assertEquals(500, delRes.removedBytes)
        assertNull(store.getActive(delivered.key))
        assertEquals(OutboxUsage(entryCount = 2, totalBytes = 1_000L), store.usage())

        // Repeat terminal transition does not overwrite or double-remove.
        val dupDel = assertIs<OutboxTerminalResult.AlreadyTerminal>(store.markCancelled(delivered.key, baseEpochMillis + 2_000L))
        assertEquals(OutboxState.DELIVERED, dupDel.record.state)

        val canRes = assertIs<OutboxTerminalResult.Transitioned>(store.markCancelled(cancelled.key, baseEpochMillis + 2_000L))
        assertEquals(OutboxState.CANCELLED, canRes.record.state)
        assertEquals(700, canRes.removedBytes)
        assertNull(store.getActive(cancelled.key))
        assertEquals(OutboxUsage(entryCount = 1, totalBytes = 300L), store.usage())

        // Recording a completed write right at deadline settles as UNCONFIRMED and removes bytes.
        val lateClaim = store.claimDue(baseEpochMillis + 5_000L, limit = 1).single()
        val lateRes = assertIs<OutboxAttemptResult.ExpiredAsUnconfirmed>(
            store.recordAttempt(lateAttempt.key, lateClaim.claim!!.claimId, baseEpochMillis + 20_000L, baseEpochMillis + 10_000L),
        )
        assertEquals(OutboxState.UNCONFIRMED, lateRes.record.state)
        assertEquals(1, lateRes.record.attemptCount)
        assertNull(store.getActive(lateAttempt.key))
        assertEquals(OutboxUsage(entryCount = 0, totalBytes = 0L), store.usage())
        assertIs<OutboxTerminalResult.NotFound>(store.markDelivered(request("MISSING").key, baseEpochMillis))
    }

    @Test
    fun lateDeliveryAndCancellationSettleDeadlineOutcomeAndRemoveBytes() {
        val store = FakeOutboxStore()
        val delNoAttempt = request("DEL0", size = 100, expiresAt = baseEpochSeconds + 10L)
        val delWithAttempt = request("DEL1", size = 110, expiresAt = baseEpochSeconds + 10L)
        val canNoAttempt = request("CAN0", size = 120, expiresAt = baseEpochSeconds + 10L)
        val canWithAttempt = request("CAN1", size = 130, expiresAt = baseEpochSeconds + 10L)

        store.enqueue(delNoAttempt, baseEpochMillis)
        store.enqueue(delWithAttempt, baseEpochMillis)
        store.enqueue(canNoAttempt, baseEpochMillis)
        store.enqueue(canWithAttempt, baseEpochMillis)

        val claims = store.claimDue(baseEpochMillis, limit = 4).associateBy { it.key }
        assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(delWithAttempt.key, claims.getValue(delWithAttempt.key).claim!!.claimId, baseEpochMillis + 5_000L, baseEpochMillis + 100L),
        )
        assertIs<OutboxAttemptResult.Updated>(
            store.recordAttempt(canWithAttempt.key, claims.getValue(canWithAttempt.key).claim!!.claimId, baseEpochMillis + 5_000L, baseEpochMillis + 100L),
        )

        val r1 = assertIs<OutboxTerminalResult.AlreadyTerminal>(store.markDelivered(delNoAttempt.key, baseEpochMillis + 10_000L))
        assertEquals(OutboxState.EXPIRED, r1.record.state)
        val r2 = assertIs<OutboxTerminalResult.AlreadyTerminal>(store.markDelivered(delWithAttempt.key, baseEpochMillis + 10_000L))
        assertEquals(OutboxState.UNCONFIRMED, r2.record.state)
        val r3 = assertIs<OutboxTerminalResult.AlreadyTerminal>(store.markCancelled(canNoAttempt.key, baseEpochMillis + 10_000L))
        assertEquals(OutboxState.EXPIRED, r3.record.state)
        val r4 = assertIs<OutboxTerminalResult.AlreadyTerminal>(store.markCancelled(canWithAttempt.key, baseEpochMillis + 10_000L))
        assertEquals(OutboxState.UNCONFIRMED, r4.record.state)

        assertEquals(OutboxUsage(entryCount = 0, totalBytes = 0L), store.usage())
    }

    @Test
    fun recordAttemptGuardsIntegerOverflow() {
        val store = FakeOutboxStore()
        val key = request("MAX_ATT").key
        val seeded = FakeOutboxStore.restoreFrom(
            FakeOutboxStore.Snapshot(
                active = listOf(
                    OutboxEntry(
                        key = key,
                        envelopeBytes = byteArrayOf(1, 2, 3),
                        createdAtEpochSeconds = baseEpochSeconds,
                        expiresAtEpochSeconds = baseEpochSeconds + 600L,
                        attemptCount = Int.MAX_VALUE,
                        state = OutboxState.AWAITING_ACK,
                        nextRetryAtEpochMillis = baseEpochMillis,
                        claim = OutboxClaim("1:1", baseEpochMillis),
                        sequence = 0L,
                    ),
                ),
                terminal = emptyList(),
                nextSequence = 1L,
                claimGeneration = 1L,
                nextClaimSequence = 2L,
            ),
        )
        assertIs<OutboxAttemptResult.AttemptLimitOverflow>(
            seeded.recordAttempt(key, "1:1", baseEpochMillis + 15_000L, baseEpochMillis + 100L),
        )
        assertEquals(Int.MAX_VALUE, seeded.getActive(key)!!.attemptCount)
        assertEquals(0, store.usage().entryCount)
    }

    @Test
    fun outboxRulesHandleExpiryBoundariesOverflowAndCanFitGuards() {
        val policy = OutboxPolicy()
        assertFalse(OutboxRules.isExpired(Long.MAX_VALUE, Long.MAX_VALUE))
        assertTrue(OutboxRules.isExpired(Long.MIN_VALUE, Long.MIN_VALUE))
        assertFalse(OutboxRules.isExpired(baseEpochSeconds + 10L, baseEpochMillis + 9_999L))
        assertTrue(OutboxRules.isExpired(baseEpochSeconds + 10L, baseEpochMillis + 10_000L))
        assertEquals(OutboxState.EXPIRED, OutboxRules.terminalStateForDeadline(0))
        assertEquals(OutboxState.UNCONFIRMED, OutboxRules.terminalStateForDeadline(1))
        assertEquals("2:5", OutboxRules.formatClaimId(2L, 5L))
        assertFailsWith<IllegalArgumentException> { OutboxRules.formatClaimId(0L, 1L) }
        assertFailsWith<IllegalArgumentException> { OutboxRules.formatClaimId(1L, 0L) }

        assertFalse(OutboxRules.canFit(currentEntries = 0, currentBytes = 0L, envelopeBytes = 0, policy = policy))
        assertFalse(OutboxRules.canFit(currentEntries = 0, currentBytes = 0L, envelopeBytes = -1, policy = policy))
        assertFalse(OutboxRules.canFit(currentEntries = -1, currentBytes = 0L, envelopeBytes = 1, policy = policy))
        assertFalse(OutboxRules.canFit(currentEntries = 0, currentBytes = -1L, envelopeBytes = 1, policy = policy))
        assertTrue(OutboxRules.canFit(currentEntries = 199, currentBytes = 0L, envelopeBytes = 1, policy = policy))
        assertFalse(OutboxRules.canFit(currentEntries = 200, currentBytes = 0L, envelopeBytes = 1, policy = policy))
        assertFalse(OutboxRules.canFit(currentEntries = 0, currentBytes = Long.MAX_VALUE, envelopeBytes = 1, policy = policy))

        assertFailsWith<IllegalArgumentException> { OutboxPolicy(maxEntries = 201) }
        assertFailsWith<IllegalArgumentException> { OutboxPolicy(maxTotalBytes = 1_048_577L) }
        assertFailsWith<IllegalArgumentException> { OutboxPolicy(maxEnvelopeBytes = 8_118) }
        assertFailsWith<IllegalArgumentException> { OutboxPolicy(maxLifetimeSeconds = 601L) }
    }
}
