# F11 Integration Guide (Temporary Store-and-Forward)

Portable implementation lives in `mesh/src/commonMain/kotlin/com/example/ripple/mesh/relay/`.

> All interfaces in `com.example.ripple.mesh.relay` are **F11-owned integration boundaries**, not final shared cross-team APIs. No F6/F7/F8/F9, `shared/`, `testing/`, `playground/`, or Gradle files were modified.

## Files

| File | Responsibility |
| --- | --- |
| `RelayQueueModels.kt` | `RelayPacketKind`, `RelayQueuePolicy`, `RelayClock`, defensively copied `RelayHoldRequest` and `RelayEntry`, `RelayDropReason`, `RelayEnqueueResult`, `RelayForwardOutcome`, `RelayForwarder`, `RelayPinListener`, `RelayDrainReport`, and redacted `RelayCounters`. |
| `RelayQueue.kt` | Bounded FIFO in-memory queue (`64` frames / `256 KiB` total, `8` frames / `32 KiB` reserved for `ACK`s, `DATA` capped at `56` frames / `224 KiB`, `min(120s, remainingPacketLifetime)` monotonic hold window, expired-first purge, drop counting, pin/unpin hooks, and session-stop cleanup). |

## Integration points

### 1. F6 — Packet metadata and frame size
- Map `Kind.DATA` / `Kind.ACK` to `RelayPacketKind.DATA` / `RelayPacketKind.ACK`.
- Pass `frameBytes` (defensively copied), `hopsLeft`, and `expiresAt` (UTC epoch seconds) directly from the decoded packet.
- F6's max wire frame is `8_196` bytes (`4`-byte length prefix + `8_192` bytes); `RelayQueuePolicy` enforces queue-wide limits (`224 KiB` for `DATA`, `256 KiB` for `ACK`).

### 2. F7 — Forwarding retry and record pinning
- Pass the `Forwarding` handle from [MeshRouter](../src/commonMain/kotlin/com/example/ripple/mesh/MeshRouter.kt) as `RelayHoldRequest.forwardingHandle`. F11 checks handle identity (`===`) to reject duplicate queueing of the same attempt handle.
- Wire `RelayPinListener`:
  - `onPinned(handle)` -> `router.setQueued(handle as Forwarding, true)`.
  - `onUnpinned(handle)` -> `router.setQueued(handle as Forwarding, false)`.
- Wire `RelayForwarder.retry(entry)` to call F7's `resume(handle, nowSeconds, neighbours, hint)` directly (do **not** re-ingest through `route(...)`, which would suppress the retained copy as a duplicate):
  - `Route.Forward` with non-empty `writes` accepted for handoff -> `HANDED_OFF` (F7 preserves hop budget and `seen`/`pending` history).
  - `Route.Forward` with empty `writes` (or blocked outbound link capacity) -> `STILL_BLOCKED` (entry keeps its original FIFO slot).
  - `Route.Expired` -> `EXPIRED`.
  - `Route.HopLimit` -> `HOP_LIMIT`.
  - `Route.Inactive` -> `INACTIVE`.
- F11 uses **strict FIFO ordering** (no ACK-priority scheduling).

### 3. F5 / F12 — Topology triggers and session lifecycle
- When a verified neighbour joins, invoke `queue.onNeighbourJoined()`.
- When outbound link queue capacity becomes available again, invoke `queue.onCapacityReturned()`.
- On session stop or node shutdown, invoke `queue.onSessionStop()` to clear and unpin all retained entries.
- On process restart, construct a fresh empty `RelayQueue` (in-memory only — no stale entries persist or forward across restarts).

### 4. F14 — Redacted diagnostics
- Read `queue.counters()` for aggregate occupancy and drop/removal counts (`rejectedDataCapacity`, `rejectedTotalCapacity`, `rejectedExpired`, `rejectedHopLimit`, `expiredRemovedCount`, `handedOffCount`, `sessionClearedCount`). No payloads, peer IDs, message IDs, or handles are exposed.

### 5. Clock and concurrency
- Back `RelayClock.monotonicMillis()` with a platform monotonic clock and `RelayClock.epochMillis()` with UTC wall clock. F11 reads both once at enqueue and pins the holding deadline to monotonic time.
- `RelayQueue` is not internally synchronized; invoke all methods on the mesh router's single event loop / mutex (matching F7 and F8).

## Unresolved integration dependencies
- Connect the internal F6 codec and F7 router to the queue inside Mesh. Keep the original forwarding handle across retries.
- Wire F5, F12 and F14 events to the queue for neighbour joins, capacity changes, shutdown and diagnostics. See the [integration sequence](../INTEGRATE_NEARBY.md#connect-the-components).
- Android host tests and AAR assembly (`:mesh:assemble`, `:mesh:testAndroidHostTest`) require an Android SDK (`ANDROID_HOME` or `local.properties`).
