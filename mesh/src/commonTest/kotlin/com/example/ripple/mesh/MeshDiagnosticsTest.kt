package com.example.ripple.mesh

import kotlin.concurrent.atomics.AtomicInt
import kotlin.concurrent.atomics.ExperimentalAtomicApi
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull

class MeshDiagnosticsTest {
    @Test
    fun initialSnapshotStartsAtZeroWithEmptyLatencyStats() {
        val diagnostics = MeshDiagnostics()
        val snapshot = diagnostics.snapshot()

        assertEquals(0L, snapshot.relayDrops)
        assertEquals(0L, snapshot.retries)
        assertEquals(0L, snapshot.duplicateDrops)
        assertEquals(0L, snapshot.disconnects)
        assertEquals(0L, snapshot.frameErrors)
        assertEquals(0L, snapshot.clockRejections)
        assertEquals(0, snapshot.peakQueuedFrames)
        assertEquals(0, snapshot.peakOutstandingFrames)
        assertEquals(0L, snapshot.peakOutstandingBytes)

        assertEquals(0L, snapshot.receiptLatency.count)
        assertEquals(0L, snapshot.receiptLatency.totalMillis)
        assertNull(snapshot.receiptLatency.minMillis)
        assertNull(snapshot.receiptLatency.maxMillis)
        assertNull(snapshot.receiptLatency.averageMillis)
    }

    @Test
    fun incrementsEachEventCounterIndependently() {
        val diagnostics = MeshDiagnostics()

        repeat(1) { diagnostics.recordRelayDrop() }
        repeat(2) { diagnostics.recordRetry() }
        repeat(3) { diagnostics.recordDuplicateDrop() }
        repeat(4) { diagnostics.recordDisconnect() }
        repeat(5) { diagnostics.recordFrameError() }
        repeat(6) { diagnostics.recordClockRejection() }

        val snapshot = diagnostics.snapshot()
        assertEquals(1L, snapshot.relayDrops)
        assertEquals(2L, snapshot.retries)
        assertEquals(3L, snapshot.duplicateDrops)
        assertEquals(4L, snapshot.disconnects)
        assertEquals(5L, snapshot.frameErrors)
        assertEquals(6L, snapshot.clockRejections)
    }

    @Test
    fun tracksMonotonicQueueAndOutstandingPeaksSeparately() {
        val diagnostics = MeshDiagnostics()

        // Queued-only peak never decreases on lower samples and stays distinct from outstanding.
        diagnostics.recordQueuedFrames(5)
        diagnostics.recordQueuedFrames(2)
        diagnostics.recordQueuedFrames(0)

        // Outstanding frames updated from both raw count and LinkFrameCapacitySnapshot.totalUsed.
        diagnostics.recordOutstandingFrames(6)
        diagnostics.recordLinkCapacity(
            LinkFrameCapacitySnapshot(
                dataUsed = 28,
                controlUsed = 4,
                maxTotalFrames = 32,
                reservedControlFrames = 4,
            ),
        )
        diagnostics.recordLinkCapacity(
            LinkFrameCapacitySnapshot(
                dataUsed = 3,
                controlUsed = 1,
                maxTotalFrames = 32,
                reservedControlFrames = 4,
            ),
        )

        // Outstanding bytes updated from both raw value and NodeByteBudgetSnapshot.totalBytesUsed.
        diagnostics.recordOutstandingBytes(1_024L)
        diagnostics.recordNodeBudget(
            NodeByteBudgetSnapshot(
                dataBytesUsed = 500_000L,
                controlBytesUsed = 65_536L,
                maxTotalBytes = 1_048_576L,
                reservedControlBytes = 65_536L,
            ),
        )
        diagnostics.recordNodeBudget(
            NodeByteBudgetSnapshot(
                dataBytesUsed = 100L,
                controlBytesUsed = 0L,
                maxTotalBytes = 1_048_576L,
                reservedControlBytes = 65_536L,
            ),
        )

        val snapshot = diagnostics.snapshot()
        assertEquals(5, snapshot.peakQueuedFrames)
        assertEquals(32, snapshot.peakOutstandingFrames)
        assertEquals(565_536L, snapshot.peakOutstandingBytes)
    }

    @Test
    fun aggregatesReceiptLatencyAndSaturatesTotalOnOverflow() {
        val diagnostics = MeshDiagnostics()

        diagnostics.recordReceiptLatencyMillis(0L)
        var snapshot = diagnostics.snapshot()
        assertEquals(1L, snapshot.receiptLatency.count)
        assertEquals(0L, snapshot.receiptLatency.totalMillis)
        assertEquals(0L, snapshot.receiptLatency.minMillis)
        assertEquals(0L, snapshot.receiptLatency.maxMillis)
        assertEquals(0.0, snapshot.receiptLatency.averageMillis)

        diagnostics.recordReceiptLatencyMillis(120L)
        diagnostics.recordReceiptLatencyMillis(30L)
        snapshot = diagnostics.snapshot()
        assertEquals(3L, snapshot.receiptLatency.count)
        assertEquals(150L, snapshot.receiptLatency.totalMillis)
        assertEquals(0L, snapshot.receiptLatency.minMillis)
        assertEquals(120L, snapshot.receiptLatency.maxMillis)
        assertEquals(50.0, snapshot.receiptLatency.averageMillis)

        // Overflow saturation: totalMillis clamps at Long.MAX_VALUE instead of wrapping negative.
        val saturating = MeshDiagnostics()
        saturating.recordReceiptLatencyMillis(Long.MAX_VALUE - 10L)
        saturating.recordReceiptLatencyMillis(50L)
        val sat = saturating.snapshot().receiptLatency
        assertEquals(2L, sat.count)
        assertEquals(Long.MAX_VALUE, sat.totalMillis)
        assertEquals(50L, sat.minMillis)
        assertEquals(Long.MAX_VALUE - 10L, sat.maxMillis)
        assertEquals(Long.MAX_VALUE.toDouble() / 2.0, sat.averageMillis)
    }

    @Test
    fun rejectsNegativeInputsWithoutMutatingState() {
        val diagnostics = MeshDiagnostics()
        diagnostics.recordQueuedFrames(3)
        diagnostics.recordOutstandingFrames(4)
        diagnostics.recordOutstandingBytes(100L)
        diagnostics.recordReceiptLatencyMillis(25L)

        assertFailsWith<IllegalArgumentException> { diagnostics.recordQueuedFrames(-1) }
        assertFailsWith<IllegalArgumentException> { diagnostics.recordOutstandingFrames(-1) }
        assertFailsWith<IllegalArgumentException> { diagnostics.recordOutstandingBytes(-1L) }
        assertFailsWith<IllegalArgumentException> { diagnostics.recordReceiptLatencyMillis(-1L) }
        assertFailsWith<IllegalArgumentException> {
            diagnostics.recordLinkCapacity(
                LinkFrameCapacitySnapshot(
                    dataUsed = -2,
                    controlUsed = 1,
                    maxTotalFrames = 32,
                    reservedControlFrames = 4,
                ),
            )
        }
        assertFailsWith<IllegalArgumentException> {
            diagnostics.recordNodeBudget(
                NodeByteBudgetSnapshot(
                    dataBytesUsed = -10L,
                    controlBytesUsed = 0L,
                    maxTotalBytes = 100L,
                    reservedControlBytes = 10L,
                ),
            )
        }

        val snapshot = diagnostics.snapshot()
        assertEquals(3, snapshot.peakQueuedFrames)
        assertEquals(4, snapshot.peakOutstandingFrames)
        assertEquals(100L, snapshot.peakOutstandingBytes)
        assertEquals(1L, snapshot.receiptLatency.count)
        assertEquals(25L, snapshot.receiptLatency.totalMillis)
        assertEquals(25L, snapshot.receiptLatency.minMillis)
        assertEquals(25L, snapshot.receiptLatency.maxMillis)
    }

    @OptIn(ExperimentalAtomicApi::class)
    @Test
    fun concurrentUpdatesProduceExactCountersPeaksAndLatencyStats() {
        val diagnostics = MeshDiagnostics()
        val workerCount = 16
        val iterations = 100
        val workerIds = AtomicInt(0)

        runConcurrently(workerCount = workerCount) {
            val id = workerIds.fetchAndAdd(1)
            repeat(iterations) { step ->
                diagnostics.recordRelayDrop()
                diagnostics.recordRetry()
                diagnostics.recordDuplicateDrop()
                diagnostics.recordDisconnect()
                diagnostics.recordFrameError()
                diagnostics.recordClockRejection()

                val queued = (id * iterations) + step + 1
                diagnostics.recordQueuedFrames(queued)
                diagnostics.recordOutstandingFrames(queued + 10)
                diagnostics.recordOutstandingBytes((queued * 100L))
                diagnostics.recordReceiptLatencyMillis((id + 1).toLong() * 10L)
            }
        }

        val expectedTotal = workerCount.toLong() * iterations.toLong()
        val expectedPeakQueued = workerCount * iterations
        val expectedLatencySum = (1..workerCount).sumOf { it.toLong() * 10L } * iterations.toLong()

        val snapshot = diagnostics.snapshot()
        assertEquals(expectedTotal, snapshot.relayDrops)
        assertEquals(expectedTotal, snapshot.retries)
        assertEquals(expectedTotal, snapshot.duplicateDrops)
        assertEquals(expectedTotal, snapshot.disconnects)
        assertEquals(expectedTotal, snapshot.frameErrors)
        assertEquals(expectedTotal, snapshot.clockRejections)

        assertEquals(expectedPeakQueued, snapshot.peakQueuedFrames)
        assertEquals(expectedPeakQueued + 10, snapshot.peakOutstandingFrames)
        assertEquals(expectedPeakQueued.toLong() * 100L, snapshot.peakOutstandingBytes)

        assertEquals(expectedTotal, snapshot.receiptLatency.count)
        assertEquals(expectedLatencySum, snapshot.receiptLatency.totalMillis)
        assertEquals(10L, snapshot.receiptLatency.minMillis)
        assertEquals(workerCount.toLong() * 10L, snapshot.receiptLatency.maxMillis)
        assertEquals(expectedLatencySum.toDouble() / expectedTotal.toDouble(), snapshot.receiptLatency.averageMillis)
    }

    @Test
    fun snapshotRepresentationContainsOnlyAggregateNumericFields() {
        val diagnostics = MeshDiagnostics()
        diagnostics.recordRelayDrop()
        diagnostics.recordRetry()
        diagnostics.recordDuplicateDrop()
        diagnostics.recordDisconnect()
        diagnostics.recordFrameError()
        diagnostics.recordClockRejection()
        diagnostics.recordQueuedFrames(4)
        diagnostics.recordOutstandingFrames(7)
        diagnostics.recordOutstandingBytes(2_048L)
        diagnostics.recordReceiptLatencyMillis(42L)

        val expectedSummary =
            "MeshDiagnosticsSnapshot(" +
                "relayDrops=1, retries=1, duplicateDrops=1, disconnects=1, " +
                "frameErrors=1, clockRejections=1, peakQueuedFrames=4, " +
                "peakOutstandingFrames=7, peakOutstandingBytes=2048, " +
                "receiptLatency=ReceiptLatencyStats(count=1, totalMillis=42, minMillis=42, maxMillis=42)" +
                ")"
        val actualSummary = diagnostics.snapshot().toString()
        assertEquals(expectedSummary, actualSummary)

        val lowered = actualSummary.lowercase()
        for (forbidden in listOf("payload", "content", "rawframe", "peerid", "messageid", "secret", "key")) {
            assertFalse(forbidden in lowered, "Unexpected sensitive field name '$forbidden' in $actualSummary")
        }
    }
}
