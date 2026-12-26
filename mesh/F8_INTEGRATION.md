# F8 Integration Guide (Return Paths and Route Reuse)

This document describes how future **F5**, **F6**, **F7**, and **F10** implementations connect to the independent F8 implementation inside `mesh/src/commonMain/kotlin/com/example/ripple/mesh/f8/` without rewriting the F8 core.

> All interfaces in `F8Contracts.kt` and identifier wrappers in `F8Identifiers.kt` are **F8-owned temporary integration boundaries**, not final shared cross-team APIs. No shared module contracts were modified.

## Core files (keep independent and unchanged)

| File | Responsibility |
| --- | --- |
| `F8Identifiers.kt` | Value-based, defensively copied `F8NodeId`, `F8MessageId`, `F8NeighbourId`, `F8ReversePathKey`, `F8RetryKey`. |
| `F8ReversePathCache.kt` | Bounded (max 512) first-seen ingress cache keyed by `(sourceId, destinationId, messageId)` retained until the original packet expires (pinned to monotonic time at receipt). |
| `F8RouteHintCache.kt` | Bounded (max 512) origin route-hint cache keyed by `destinationId` with 60s monotonic expiry and oldest-entry eviction. |
| `F8ReturnPathCoordinator.kt` | Enforces hop bounds, verification/matching checks, direct-link eligibility checks, neighbour eligibility, disconnect invalidation, bounded retry-hint invalidation/bypass (up to 600s max packet lifetime), and fallback delegation. |

## Boundary files (replace or adapt during team integration)

| File | Role |
| --- | --- |
| `F8Contracts.kt` | Temporary F8-owned interfaces and observation/result models. Replace callers with thin adapters once real team APIs land. |
| `F8Adapters.kt` | `F8IntegrationBindings`, `createF8ReturnPathCoordinator`, and overflow-safe time helper (`F8TimeMath`). Add real F5/F6/F7/F10 adapter wrappers here or in the owning package. |

## Expiry semantics

- **Reverse-path entries**: retained until the original DATA packet's `expiresAt` (computed once at receipt from `expiresAtEpochSeconds - nowEpochMillis` and pinned to `F8Clock.monotonicMillis()`). Not capped at 60 seconds, so multi-hop ACKs arriving during F10's later retries (up to the 600s default packet lifetime) can still follow the recorded reverse path. Duplicates never overwrite the ingress neighbour or extend expiry.
- **Learned route hints**: reusable for at most **60 seconds** (`F8Policy.maxRouteTtlMillis`) on monotonic time from receipt of a verified matching ACK.
- **Retry bypass entries**: bounded at **600 seconds** (`F8Policy.maxRetryBypassTtlMillis`, matching F6's maximum packet lifetime) and 512 entries so a bypass cannot expire while F10's 15s/30s/60s retries are still active and a route hint for the failed hop could still be re-learned. Always cleared explicitly on terminal outcomes or confirmed ACK.

## Integration points

### 1. F5 — Neighbour status and link loss
- Adapt F5's verified neighbour registry (and optional F14 congestion/queue-depth signals) to `F8NeighbourEligibility.statusOf(neighbourId)`:
  - Active, healthy verified link -> `ELIGIBLE`
  - Closed/lost link -> `DISCONNECTED`
  - Backpressured/saturated link queue -> `CONGESTED`
  - Idle/unhealthy link awaiting probe recovery -> `STALE`
  - Otherwise unsuitable (e.g., policy/radio restriction) -> `INELIGIBLE`
- Map F5's verified peer ID (or per-link identifier) into `F8NeighbourId`.
- Supply `F8DirectPeerLookup.directLinkTo(destinationId)` returning the verified direct `F8NeighbourId` (or `null` if none exists). F8 checks exclusion, incoming neighbour, and `F8NeighbourEligibility` before preferring that direct link; if the direct link is unusable, F8 continues to an eligible hint or F7 fallback instead of dropping the packet.
- When F5 closes a verified neighbour link, invoke `coordinator.onNeighbourDisconnected(neighbourId)`:
  - Immediately removes all `reversePathCache` and `routeHintCache` entries referencing that neighbour.
  - Intentionally **retains** any active `retryBypasses` entries referencing that neighbour until `clearRetryBypass(...)`, a verified ACK for that message, or `maxRetryBypassTtlMillis` expiry (up to 600s), preventing a flapping link from being immediately reused on the same failed message.

### 2. F6 — Packet IDs and DATA/ACK mapping
- Decode wire frames in F6 first (validating header, length, version, lifetime, and `hopsLeft`).
- Map F6's 16-byte `sourceId`, `destinationId`, and `messageId` into `F8NodeId` and `F8MessageId` (defensively copied).
- For inbound `DATA` (with `hopsLeft` in `0..3`), pass `F8DataObservation` to `coordinator.onDataReceived(...)`. F8 reads a single `(monotonicMillis, epochMillis)` clock snapshot per observation so packet expiry cannot race against duplicate detection.
- For inbound `ACK` (with `hopsLeft` in `0..3`), pass `F8AckObservation` to `coordinator.onAckReceived(...)` **only** with `isVerified` set from F10/Identity verification.
- `onAckReceived` neighbour policy:
  - `DISCONNECTED`: invalidates the neighbour and returns `REJECTED_DISCONNECTED`.
  - `STALE` / `INELIGIBLE`: returns `REJECTED_STALE` / `REJECTED_INELIGIBLE` (does not cache unusable links).
  - `CONGESTED`: **still learns** the route because congestion is transient backpressure rather than route invalidity; `lookupDataHint` skips the hint while congestion persists and reuses it if congestion clears within 60s.

### 3. F7 — Hint lookup, `Stop` vs `Fallback`, and hop limit
- Keep F7 responsible for deduplication (`(sourceId, attemptId)`), hop-budget decrementing, and controlled flooding.
- Routing order in F7:
  1. Deliver locally if destination matches local node (even at `hopsLeft == 0`).
  2. Stop if `hopsLeft == 0`.
  3. Query F8 (`lookupAckHint` / `lookupDataHint`, or `resolveAckNextHops` / `resolveDataNextHops`).
- Interpreting `F8NextHopResolution`:
  - `Hinted(nextHop, source)`: forward to `nextHop`. If local write fails in F5/F7, fall back immediately to F7 controlled flooding for that attempt.
  - `Stop(DIRECT_LINK_PREFERRED)`: a **usable** (eligible, non-excluded, non-ingress) direct verified link exists — transmit directly over that link. (This is **not** a packet drop.)
  - `Stop(HOP_BUDGET_EXHAUSTED)`: `remainingHops <= 0` or `> 4` — do **not** forward or flood.
  - `Fallback(targets, reason)`: transmit via F7's controlled-flooding `targets` excluding ingress, already-seen, pending, and previously used peers for the attempt.
- F8 never returns a forwarding hint when `remainingHops <= 0` or `remainingHops > 4`.

### 4. F10 — Verified ACKs and receipt timeouts
- Supply `F8PendingSendMatcher.isAwaitingAck(destinationId, messageId)` from F10's active outgoing send table so unrelated, late, or already-settled ACKs never teach routes.
- Only after cryptographic receipt verification by `IdentityPort` and matching against an active outgoing send should F10 call `coordinator.onAckReceived(...)` with `isVerified = true`. A `LEARNED` ACK also clears any retry bypass for that `(sourceId, messageId)`.
- When an F10 receipt timeout expires for a send attempt, call `coordinator.onReceiptTimeout(destinationId, messageId, failedNextHop)`. F10 should retain the `failedNextHop` chosen by F7 for that attempt when available; otherwise pass `null` to clear the destination hint unconditionally and bypass all hints for that `messageId`.
- On delivery confirmation, cancellation, or deadline expiry, call `coordinator.clearRetryBypass(destinationId, messageId)`.
- F10 continues to own retry scheduling (15s/30s/60s), attempt tracking, durable `DeliverySink` handling, and ACK generation.

### 5. Time source and concurrency
- Back `F8Clock.monotonicMillis()` with the platform monotonic clock (e.g., `System.nanoTime() / 1_000_000L` or `TimeSource.Monotonic`) and `F8Clock.epochMillis()` with UTC wall clock.
- F8 classes are not internally synchronized; invoke them from the router's single coroutine dispatcher / actor / mutex.

## Remaining limitations
- Real F5, F6, F7, and F10 implementations are not yet integrated in this branch; verification uses deterministic test fakes inside `mesh/src/commonTest/`.
- Android host tests and AAR assembly (`:mesh:assemble`, `:mesh:testAndroidHostTest`) require an Android SDK (`ANDROID_HOME` or `local.properties`).
- `F8NodeId`, `F8MessageId`, and `F8NeighbourId` accept any non-empty byte array; F6 adapter supplies 16-byte wire identifiers.
- Per-entry `bypassedNeighbours` inside `RetryBypassEntry` is practically bounded by F10's retry count, while the outer `retryBypasses` map is strictly capped at 512 entries.
- When `resolveDataNextHops` delegates to F7 fallback after a receipt timeout, `bypassedNeighbours` is intentionally not injected into `fallbackRouter`'s `excludedNeighbours`, allowing F7 controlled flooding to explore alternate paths even through neighbours behind the failed link.
