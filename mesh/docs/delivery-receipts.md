# F10 Integration Guide (Delivery Receipts and Retransmission)

Portable implementation lives in `mesh/src/commonMain/kotlin/com/example/ripple/mesh/receipts/`.

> All interfaces and ID wrappers in `com.example.ripple.mesh.receipts` are **F10-owned integration boundaries**, not final shared cross-team APIs. No F6/F7/F8/F9/F11, `security/`, `androidApp/`, `desktopApp/`, `shared/`, `testing/`, `playground/`, or Gradle files were modified.

## Files

| File | Responsibility |
| --- | --- |
| `ReceiptModels.kt` | Value-equal defensively copied IDs, `F10DeliveryState`, `F10Policy` (`15s`/`30s`/`60s`, `4` sends, `4` hops, `600s` max lifetime), `F10Clock`, `F10AttemptIdGenerator`, packet/ACK models, `F10DeliverySink`, `F10ReceiptCrypto`, `F10RouteFeedback`, `F10OutboxHook`, delivery vs diagnostic events, and sealed result types. |
| `DeliveryReceiptCoordinator.kt` | Synchronous deterministic state machine handling verified `DATA` acceptance and reversed protected `ACK` creation, origin receipt validation, per-round first-write attempt counting, `15s`/`30s`/`60s` retries + listen-only after 4 sends, isolation pause/reconnect resume, terminal outcome preservation, and diagnostic-only write/relay events. |

## Integration points

### 1. Security (`IdentityPort` / `RippleCrypto`)
- **Blocker**: `security/AGENTS.md` defines `RippleCrypto` without receipt creation or verification methods.
- Wire `F10ReceiptCrypto`:
  - `verifyEnvelope(packet)`: verify inbound `DATA` before calling `DeliverySink`.
  - `createProtectedReceipt(...)`: generate sealed authenticated receipt bound to `(ackSourceId, ackDestinationId, messageId, createdAt, expiresAt)`.
  - `verifyReceipt(...)`: cryptographically verify inbound `ACK` against expected sender, receiver, and message ID before confirming delivery or notifying F8.

### 2. Android / Desktop (`DeliverySink`)
- **Upstream dedup alignment & remaining API mismatch**: Upstream PR #10 updated `androidApp`'s SQLDelight schema (`ReceivedEnvelope.sq`) and `Receiver.kt` to deduplicate by `PRIMARY KEY (sourceId, messageId)`, matching F10's unique key. However, `androidApp/AGENTS.md` and `MeshService.send` KDoc still describe `messageId`-only deduplication, `ReceivedEnvelope.sq` tracks `receivedAt` + `deleteBefore` instead of `expiresAt`, and `androidApp`'s `DeliverySink` (`suspend fun onEnvelope(envelope: Envelope): DeliveryDecision` using `String` IDs with no `expiresAt`) differs from Mesh's synchronous 16-byte `ByteArray` `F10DeliverySink.accept(...)`.
- Production `DeliverySink` must provide **durable** duplicate detection through packet expiry, including across process restarts, returning `ACCEPTED` or `ALREADY_ACCEPTED` only after durable commit succeeds (`REJECTED` or `STORAGE_FAILED` produces no `ACK`).

### 3. F6 — Packet codec and wire mapping
- Map 16-byte `sourceId`, `destinationId`, `messageId`, `attemptId`, `createdAt`, `expiresAt`, `hopsLeft`, and `protectedPayload` into `F10InboundPacket` / from `F10OutboundAck`.
- F10 caps generated `ACK` expiry at the `DATA` deadline and generates a fresh `attemptId` for every `ACK` and every retry round.

### 4. F7 — Routing, fan-out, and frame-write callbacks
- On dispatch tick (or `onReconnected`), send each `F10DispatchRound` from `pollDueRounds()` using its fresh `attemptId`. `pollDueRounds` allocates and validates all attempt IDs before mutating sends or firing `onReceiptTimeout`.
- Call `onFrameWriteCompleted(key, attemptId, targetNeighbourId)` whenever a complete frame write finishes. Only the **first** write in the active round increments `attemptCount` and advances the retry timer; extra fan-out writes and stale rounds emit diagnostics only.
- Multiple writes in the same round targeting the **same** neighbour preserve `failedNextHop`; writes targeting **different** neighbours clear `failedNextHop` to `null`.
- Call `onRoundFinishedWithoutWrite(key, attemptId)` if a dispatched round finishes with zero completed writes so no attempt is consumed.
- Call `onRelayEnqueuedDiagnostic(key, attemptId)` for relay-enqueue telemetry only (never marks delivery).

### 5. F8 — Return paths and route hints (`com.example.ripple.mesh.routing`)
- Back `F8PendingSendMatcher.isAwaitingAck(destinationId, messageId)` with `coordinator.isAwaitingAck(destinationId, messageId)`.
- `isAwaitingAck` returns `false` once a send reaches its deadline even before `sweepExpired()` runs (without mutating state).
- Wire `F10RouteFeedback`:
  - `onVerifiedMatchingAck` -> F8 `onAckReceived` with `isVerified = true`. F10 invokes this **before** settling `DELIVERED`, so `isAwaitingAck` is still `true` while F8 validates the match.
  - `onReceiptTimeout` -> F8 `onReceiptTimeout` (`failedNextHop` is non-null when all writes in the timed-out round targeted the same neighbour; `null` when multiple distinct neighbours were written).
  - `clearRetryBypass` -> F8 `clearRetryBypass`.

### 6. F9 — Offline sender outbox (`com.example.ripple.mesh.outbox`)
- Wire `F10OutboxHook` to `OutboxStore` (`recordAttempt`, `releaseClaim`, `markDelivered`, `markCancelled`, `purgeExpired`).
- On a first completed frame write arriving at or after the deadline, F10 calls `onAttemptRecorded(key, attemptCount = 1, ...)` **before** `onTerminal(key, UNCONFIRMED, attemptCount = 1, ...)`, keeping F9's persisted attempt count consistent so the deadline outcome is `UNCONFIRMED` rather than `EXPIRED`.
- **Pending ownership decision**: SQLite persistence ownership for `OutboxStore` between `androidApp/`/`desktopApp/` and `mesh/` remains unresolved.

### 7. F5 / F12 — Isolation and reconnection
- Call `setIsolated(true)` when no verified links exist (pauses retries and releases unstarted rounds without burning attempts).
- Call `onReconnected()` when a verified link returns to resume eligible unexpired sends without resetting deadlines or attempt counts.

## Concurrency, retention & testing notes
- `DeliveryReceiptCoordinator` is synchronous and not internally synchronized; invoke all methods from the mesh event loop / single scheduler (wrapping blocking SQLite/sink calls off-thread when integrated with coroutines).
- **Callback re-entrancy**: `setIsolated` and `sweepExpired` snapshot affected entries before invoking external callbacks so re-entrant `registerSend` calls do not trigger `ConcurrentModificationException`.
- **Attempt-ID collision handling**: `handleInboundData` regenerates up to 8 times if `attemptIdGenerator` collides with `packet.attemptId` and returns `NoAckReceiptCreationFailed` rather than throwing if exhausted.
- **Terminal-record retention**: settled sends (`DELIVERED`, `UNCONFIRMED`, `EXPIRED`, `CANCELLED`) are currently retained in memory so duplicate `registerSend` calls remain rejected and repeat/late ACKs preserve their terminal result. A production implementation must bound memory using a retention/pruning policy (retaining tombstones at least through `expiresAt` plus any late-ACK/retry grace window) aligned with F9's outbox tombstone policy.
- `FakeDeliverySink` in `DeliveryReceiptCoordinatorTest.kt` is strictly an **in-memory test double** with `snapshot()`/`restoreFrom()` to test F10's duplicate-acceptance and fault-handling contract across simulated restarts. It does **not** prove real SQLDelight/SQLCipher or disk durability.
- Android host tests and AAR assembly (`:mesh:assemble`, `:mesh:testAndroidHostTest`) require an Android SDK (`ANDROID_HOME` or `local.properties`).
