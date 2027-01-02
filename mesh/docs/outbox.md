# F9 Integration Guide (Offline Sender Outbox)

Portable core lives in `mesh/src/commonMain/kotlin/com/example/ripple/mesh/outbox/`.

> `OutboxStore`, `OutboxNodeId`, `OutboxMessageId`, and related types in `com.example.ripple.mesh.outbox` are **F9-owned portable contracts**, not final shared cross-team APIs. No `shared/`, Gradle, or dependency files were modified.

## Files

| File | Responsibility |
| --- | --- |
| `OutboxModels.kt` | Value-equal defensively copied IDs, `OutboxKey`, `OutboxState`, `OutboxPolicy`, `OutboxClaim`, `OutboxEntry`, `OutboxTerminalRecord`, `OutboxEnqueueRequest`, `OutboxUsage`, reports, and sealed result types. |
| `OutboxValidation.kt` | Reusable `OutboxRules` (overflow-safe `isExpired`, `terminalStateForDeadline`, `formatClaimId`, envelope + 1..600s lifetime validation, hardened `canFit`, `isDue`, `claimOrderComparator`). |
| `OutboxStore.kt` | Portable atomic storage contract covering idempotent enqueue, expiry purge, store-generated claiming, attempt persistence, claim release, expiry-aware terminal transitions, and startup recovery. |

## Store-generated claim-token contract

- `claimDue(nowEpochMillis, limit)` generates claim IDs **inside the store** (callers do not supply IDs).
- Production stores must persist two monotonic counters (e.g., a single-row metadata table in SQLite):
  - `claimGeneration` (starts at `1`, incremented atomically on every `recoverOnStartup`).
  - `nextClaimSequence` (starts at `1`, incremented atomically per claimed entry).
- Format tokens with `OutboxRules.formatClaimId(claimGeneration, claimSequence)` (`"<generation>:<sequence>"`).
- Incrementing `claimGeneration` on recovery guarantees a stale pre-restart token can never match a post-recovery claim even if a sequence counter were ever reset.
- `claimDue` is **all-or-nothing**: claim ID generation and uniqueness checks complete inside the transaction (or before mutating state); any failure rolls back so zero entries are left partially claimed.

## Production persistence and ownership

F9 defines storage for sealed outbound envelopes. Android’s app queue stores outgoing app messages. The [F13 JVM SQLite store](f13.md#sqlite-job-and-reply-storage) implements `DesktopInbox` and `ReplyOutbox`. Neither implements F9’s `OutboxStore`.

The [Mesh build](../build.gradle.kts) includes SQLite JDBC for F13 in `jvmMain`. Android still needs a durable F9 adapter. Coordinate platform ownership with Android and Desktop before adding another database or retry scheduler.

Before production durability is complete, the teams must decide:
1. **Ownership**: Whether `androidApp/` and `desktopApp/` provide platform SQLite implementations of `OutboxStore`, or whether `mesh/` owns SQLite adapters in `androidMain`/`jvmMain`.
2. **Dependency choice**: Reuse an approved SQLite library already present in `gradle/libs.versions.toml` (e.g., SQLDelight / SQLCipher / AndroidX SQLite) or add an approved JVM/Android library, declaring it only in the owning module.
3. **Transaction & schema requirements**:
   - Primary/unique constraint on `(sourceId, destinationId, messageId)`.
   - Persisted metadata row for `claimGeneration` and `nextClaimSequence` (plus optional `UNIQUE` constraint on active `claimId`).
   - Columns for `envelopeBytes` (nullable once terminal), `createdAtEpochSeconds`, `expiresAtEpochSeconds`, `attemptCount`, `state`, `nextRetryAtEpochMillis`, `claimId`, `claimedAtEpochMillis`, `sequence`, and `terminatedAtEpochMillis`.
   - Use write-locked single transactions (e.g., SQLite `BEGIN IMMEDIATE`) per `enqueue`, `claimDue`, `recordAttempt`, `releaseClaim`, `markDelivered`, `markCancelled`, `purgeExpired`, and `recoverOnStartup` so concurrent callers cannot violate the 200-entry / 1 MiB caps, double-claim entries, or race terminal transitions.
   - Terminal transitions must update `state`/`terminatedAtEpochMillis` and set `envelopeBytes = NULL` (or delete pending-bytes row) inside the **same transaction**.
   - `markDelivered` and `markCancelled` must check deadline expiry first and settle `EXPIRED`/`UNCONFIRMED` (returning `AlreadyTerminal`) if `nowEpochMillis >= expiresAt`.
   - Terminal tombstone retention/pruning policy (how long `DELIVERED`, `UNCONFIRMED`, `EXPIRED`, `CANCELLED` rows are kept before deletion without breaking idempotency across active packet lifetimes).
   - WAL / fsync durability verification across real process kill and restart on Android and Windows/JVM.

## What F10 needs to integrate

F9 intentionally excludes retry scheduling, backoff timers, transport writes, and ACK lifecycle. F10 connects via `OutboxStore` using a **single scheduler**:

1. **Startup**: Call `recoverOnStartup(nowEpochMillis)` before scheduling any sends. This bumps `claimGeneration`, settles expired active entries (`EXPIRED` if `attemptCount == 0`, `UNCONFIRMED` if `attemptCount > 0`), and clears interrupted claims without resetting `expiresAtEpochSeconds`, `attemptCount`, `state`, or `nextRetryAtEpochMillis`.
2. **New send**: Call `enqueue(request, nowEpochMillis)` **before** the first outbound write. Only transmit after `OutboxEnqueueResult.Enqueued` (handle `Duplicate`, `AlreadyTerminal`, `Expired`, `InvalidEnvelope`, `OversizedEnvelope`, `QueueFull`).
3. **Dispatch loop**: Call `claimDue(nowEpochMillis, limit)` to reserve due entries with store-generated persisted claims.
4. **Completed write**: After the first complete outbound frame in a round is written, call `recordAttempt(key, claimId, nextRetryAtEpochMillis, nowEpochMillis)` with F10's retry time (`>= nowEpochMillis`; 15s, 30s, 60s schedule owned by F10). If the deadline has passed, `recordAttempt` settles `UNCONFIRMED` and removes pending bytes.
5. **No write / paused while isolated**: Call `releaseClaim(key, claimId, nextRetryAtEpochMillis)` so `attemptCount` and `expiresAtEpochSeconds` remain unchanged.
6. **Terminal events**:
   - Verified receipt from intended recipient -> `markDelivered(key, nowEpochMillis)` (late receipts after deadline settle `EXPIRED`/`UNCONFIRMED` and return `AlreadyTerminal`).
   - Local cancel -> `markCancelled(key, nowEpochMillis)` (likewise checks expiry first).
   - Periodic sweep / wakeup -> `purgeExpired(nowEpochMillis)`.
7. **Policy defaults**: `maxEntries = 200`, `maxTotalBytes = 1_048_576` (1 MiB), `maxEnvelopeBytes = 8_117` (F6 `protectedPayload` sealed envelope limit), `maxLifetimeSeconds = 600` (F6 max lifetime). If integration later stores full framed packets (`8_196` bytes including headers), agree on the size field and update `OutboxPolicy` together.
8. **Concurrency**: `OutboxStore` is synchronous with no coroutine dependency (matches `mesh/build.gradle.kts`). Run all calls from a single scheduler/actor or serialize access in the persistence adapter (wrapping blocking SQLite calls on an IO dispatcher when async callers integrate).

## Testing note

`FakeOutboxStore` in `mesh/src/commonTest/kotlin/com/example/ripple/mesh/outbox/FakeOutboxStore.kt` is strictly an **in-memory test double** with a snapshot/restore helper for deterministic restart-recovery unit tests. It does **not** prove real SQLite transaction atomicity, disk persistence, or OS process-restart durability.
