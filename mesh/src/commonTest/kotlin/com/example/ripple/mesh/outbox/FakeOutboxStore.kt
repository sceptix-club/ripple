package com.example.ripple.mesh.outbox

/**
 * In-memory **TEST DOUBLE** implementing [OutboxStore] for deterministic unit tests.
 *
 * Strictly for `mesh/src/commonTest/`. Uses [OutboxRules] to mirror policy, expiry,
 * capacity, claim, and recovery semantics, plus [snapshot] / [restoreFrom] to simulate
 * process restarts. Does **not** prove real SQLite atomicity, disk durability, or
 * OS process-restart persistence.
 */
internal class FakeOutboxStore(
    private val policy: OutboxPolicy = OutboxPolicy(),
    private val claimIdFactory: (generation: Long, sequence: Long) -> String = OutboxRules::formatClaimId,
) : OutboxStore {
    internal data class Snapshot(
        val active: List<OutboxEntry>,
        val terminal: List<OutboxTerminalRecord>,
        val nextSequence: Long,
        val claimGeneration: Long,
        val nextClaimSequence: Long,
    )

    private val active = LinkedHashMap<OutboxKey, OutboxEntry>()
    private val terminal = LinkedHashMap<OutboxKey, OutboxTerminalRecord>()
    private var nextSequence: Long = 0L
    private var claimGeneration: Long = 1L
    private var nextClaimSequence: Long = 1L

    override fun enqueue(request: OutboxEnqueueRequest, nowEpochMillis: Long): OutboxEnqueueResult {
        OutboxRules.validateRequest(request, policy)?.let { return it }

        active[request.key]?.let { existing ->
            if (OutboxRules.isExpired(existing.expiresAtEpochSeconds, nowEpochMillis)) {
                val record = settleTerminal(
                    existing = existing,
                    state = OutboxRules.terminalStateForDeadline(existing.attemptCount),
                    attemptCount = existing.attemptCount,
                    nowEpochMillis = nowEpochMillis,
                )
                return OutboxEnqueueResult.AlreadyTerminal(record)
            }
            return OutboxEnqueueResult.Duplicate(existing)
        }
        terminal[request.key]?.let { return OutboxEnqueueResult.AlreadyTerminal(it) }

        if (OutboxRules.isExpired(request.expiresAtEpochSeconds, nowEpochMillis)) {
            return OutboxEnqueueResult.Expired
        }

        purgeExpired(nowEpochMillis)

        val currentUsage = usage()
        val envelopeSize = request.envelopeSize
        if (!OutboxRules.canFit(currentUsage.entryCount, currentUsage.totalBytes, envelopeSize, policy)) {
            return OutboxEnqueueResult.QueueFull(
                currentEntries = currentUsage.entryCount,
                currentBytes = currentUsage.totalBytes,
                requiredBytes = envelopeSize,
                maxEntries = policy.maxEntries,
                maxTotalBytes = policy.maxTotalBytes,
            )
        }

        val entry = OutboxEntry(
            key = request.key,
            envelopeBytes = request.envelopeBytes(),
            createdAtEpochSeconds = request.createdAtEpochSeconds,
            expiresAtEpochSeconds = request.expiresAtEpochSeconds,
            attemptCount = 0,
            state = OutboxState.QUEUED,
            nextRetryAtEpochMillis = request.firstAttemptAtEpochMillis,
            claim = null,
            sequence = nextSequence++,
        )
        active[request.key] = entry
        return OutboxEnqueueResult.Enqueued(entry)
    }

    override fun claimDue(
        nowEpochMillis: Long,
        limit: Int,
    ): List<OutboxEntry> {
        require(limit >= 0) { "limit must be non-negative" }
        purgeExpired(nowEpochMillis)
        if (limit == 0) return emptyList()

        val due = active.values
            .filter { OutboxRules.isDue(it, nowEpochMillis) }
            .sortedWith(OutboxRules.claimOrderComparator)
            .take(limit)
        if (due.isEmpty()) return emptyList()

        // Generate and validate every claim token before mutating store state (all-or-nothing).
        val activeClaimIds = active.values.mapNotNullTo(HashSet()) { it.claim?.claimId }
        val batchClaimIds = HashSet<String>(due.size)
        val stagedUpdates = ArrayList<OutboxEntry>(due.size)
        var tentativeSeq = nextClaimSequence

        for (entry in due) {
            check(tentativeSeq < Long.MAX_VALUE) { "Claim sequence exhausted" }
            val claimId = claimIdFactory(claimGeneration, tentativeSeq++)
            val claim = OutboxClaim(
                claimId = claimId,
                claimedAtEpochMillis = nowEpochMillis,
            )
            check(claim.claimId !in activeClaimIds && batchClaimIds.add(claim.claimId)) {
                "Duplicate claim ID generated"
            }
            stagedUpdates.add(entry.copyWith(claim = claim))
        }

        nextClaimSequence = tentativeSeq
        for (updated in stagedUpdates) {
            active[updated.key] = updated
        }
        return stagedUpdates
    }

    override fun recordAttempt(
        key: OutboxKey,
        claimId: String,
        nextRetryAtEpochMillis: Long,
        nowEpochMillis: Long,
    ): OutboxAttemptResult {
        val existing = active[key]
            ?: return terminal[key]?.let { OutboxAttemptResult.AlreadyTerminal(it) }
                ?: OutboxAttemptResult.NotFound

        if (existing.claim?.claimId != claimId) {
            return OutboxAttemptResult.ClaimMismatch
        }
        if (existing.attemptCount == Int.MAX_VALUE) {
            return OutboxAttemptResult.AttemptLimitOverflow
        }

        val newAttemptCount = existing.attemptCount + 1
        if (OutboxRules.isExpired(existing.expiresAtEpochSeconds, nowEpochMillis)) {
            val record = settleTerminal(
                existing = existing,
                state = OutboxState.UNCONFIRMED,
                attemptCount = newAttemptCount,
                nowEpochMillis = nowEpochMillis,
            )
            return OutboxAttemptResult.ExpiredAsUnconfirmed(record)
        }
        if (nextRetryAtEpochMillis < nowEpochMillis) {
            return OutboxAttemptResult.InvalidRetryTime(
                nextRetryAtEpochMillis = nextRetryAtEpochMillis,
                nowEpochMillis = nowEpochMillis,
            )
        }

        val updated = existing.copyWith(
            attemptCount = newAttemptCount,
            state = OutboxState.AWAITING_ACK,
            nextRetryAtEpochMillis = nextRetryAtEpochMillis,
            claim = null,
        )
        active[key] = updated
        return OutboxAttemptResult.Updated(updated)
    }

    override fun releaseClaim(
        key: OutboxKey,
        claimId: String,
        nextRetryAtEpochMillis: Long?,
    ): OutboxReleaseResult {
        val existing = active[key]
            ?: return terminal[key]?.let { OutboxReleaseResult.AlreadyTerminal(it) }
                ?: OutboxReleaseResult.NotFound

        if (existing.claim?.claimId != claimId) {
            return OutboxReleaseResult.ClaimMismatch
        }

        val updated = existing.copyWith(
            nextRetryAtEpochMillis = nextRetryAtEpochMillis ?: existing.nextRetryAtEpochMillis,
            claim = null,
        )
        active[key] = updated
        return OutboxReleaseResult.Released(updated)
    }

    override fun markDelivered(key: OutboxKey, nowEpochMillis: Long): OutboxTerminalResult =
        transitionTerminal(key, OutboxState.DELIVERED, nowEpochMillis)

    override fun markCancelled(key: OutboxKey, nowEpochMillis: Long): OutboxTerminalResult =
        transitionTerminal(key, OutboxState.CANCELLED, nowEpochMillis)

    override fun purgeExpired(nowEpochMillis: Long): OutboxPurgeReport {
        var expiredCount = 0
        var unconfirmedCount = 0
        val toSettle = active.values
            .filter { OutboxRules.isExpired(it.expiresAtEpochSeconds, nowEpochMillis) }
            .toList()

        for (entry in toSettle) {
            val terminalState = OutboxRules.terminalStateForDeadline(entry.attemptCount)
            settleTerminal(entry, terminalState, entry.attemptCount, nowEpochMillis)
            if (terminalState == OutboxState.EXPIRED) {
                expiredCount++
            } else {
                unconfirmedCount++
            }
        }
        return OutboxPurgeReport(expiredCount, unconfirmedCount)
    }

    override fun recoverOnStartup(nowEpochMillis: Long): OutboxRecoveryReport {
        check(claimGeneration < Long.MAX_VALUE) { "Claim generation exhausted" }
        claimGeneration++
        val purge = purgeExpired(nowEpochMillis)
        var recoveredClaimCount = 0
        val keys = active.keys.toList()
        for (key in keys) {
            val entry = active.getValue(key)
            if (entry.claim != null) {
                active[key] = entry.copyWith(claim = null)
                recoveredClaimCount++
            }
        }
        return OutboxRecoveryReport(
            restoredActiveCount = active.size,
            recoveredClaimCount = recoveredClaimCount,
            expiredCount = purge.expiredCount,
            unconfirmedCount = purge.unconfirmedCount,
        )
    }

    override fun getActive(key: OutboxKey): OutboxEntry? = active[key]

    override fun getTerminal(key: OutboxKey): OutboxTerminalRecord? = terminal[key]

    override fun usage(): OutboxUsage {
        var bytes = 0L
        for (entry in active.values) {
            bytes += entry.envelopeSize.toLong()
        }
        return OutboxUsage(entryCount = active.size, totalBytes = bytes)
    }

    override fun listActive(): List<OutboxEntry> =
        active.values.sortedWith(OutboxRules.claimOrderComparator)

    /** Captures a deep copy of current persisted state to simulate process restart in tests. */
    fun snapshot(): Snapshot = Snapshot(
        active = active.values.map { it.copyWith() },
        terminal = terminal.values.toList(),
        nextSequence = nextSequence,
        claimGeneration = claimGeneration,
        nextClaimSequence = nextClaimSequence,
    )

    private fun transitionTerminal(
        key: OutboxKey,
        state: OutboxState,
        nowEpochMillis: Long,
    ): OutboxTerminalResult {
        val existing = active[key]
            ?: return terminal[key]?.let { OutboxTerminalResult.AlreadyTerminal(it) }
                ?: OutboxTerminalResult.NotFound

        if (OutboxRules.isExpired(existing.expiresAtEpochSeconds, nowEpochMillis)) {
            val expiredRecord = settleTerminal(
                existing = existing,
                state = OutboxRules.terminalStateForDeadline(existing.attemptCount),
                attemptCount = existing.attemptCount,
                nowEpochMillis = nowEpochMillis,
            )
            return OutboxTerminalResult.AlreadyTerminal(expiredRecord)
        }

        val removedBytes = existing.envelopeSize
        val record = settleTerminal(existing, state, existing.attemptCount, nowEpochMillis)
        return OutboxTerminalResult.Transitioned(record, removedBytes)
    }

    private fun settleTerminal(
        existing: OutboxEntry,
        state: OutboxState,
        attemptCount: Int,
        nowEpochMillis: Long,
    ): OutboxTerminalRecord {
        active.remove(existing.key)
        val record = OutboxTerminalRecord(
            key = existing.key,
            state = state,
            createdAtEpochSeconds = existing.createdAtEpochSeconds,
            expiresAtEpochSeconds = existing.expiresAtEpochSeconds,
            attemptCount = attemptCount,
            terminatedAtEpochMillis = nowEpochMillis,
        )
        terminal[existing.key] = record
        return record
    }

    private fun OutboxEntry.copyWith(
        attemptCount: Int = this.attemptCount,
        state: OutboxState = this.state,
        nextRetryAtEpochMillis: Long = this.nextRetryAtEpochMillis,
        claim: OutboxClaim? = this.claim,
    ): OutboxEntry = OutboxEntry(
        key = key,
        envelopeBytes = envelopeBytes(),
        createdAtEpochSeconds = createdAtEpochSeconds,
        expiresAtEpochSeconds = expiresAtEpochSeconds,
        attemptCount = attemptCount,
        state = state,
        nextRetryAtEpochMillis = nextRetryAtEpochMillis,
        claim = claim,
        sequence = sequence,
    )

    companion object {
        fun restoreFrom(
            snapshot: Snapshot,
            policy: OutboxPolicy = OutboxPolicy(),
            claimIdFactory: (generation: Long, sequence: Long) -> String = OutboxRules::formatClaimId,
        ): FakeOutboxStore {
            val restored = FakeOutboxStore(policy, claimIdFactory)
            for (entry in snapshot.active) {
                restored.active[entry.key] = OutboxEntry(
                    key = entry.key,
                    envelopeBytes = entry.envelopeBytes(),
                    createdAtEpochSeconds = entry.createdAtEpochSeconds,
                    expiresAtEpochSeconds = entry.expiresAtEpochSeconds,
                    attemptCount = entry.attemptCount,
                    state = entry.state,
                    nextRetryAtEpochMillis = entry.nextRetryAtEpochMillis,
                    claim = entry.claim,
                    sequence = entry.sequence,
                )
            }
            for (record in snapshot.terminal) {
                restored.terminal[record.key] = record
            }
            restored.nextSequence = snapshot.nextSequence
            restored.claimGeneration = snapshot.claimGeneration
            restored.nextClaimSequence = snapshot.nextClaimSequence
            return restored
        }
    }
}
