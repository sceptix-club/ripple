# How Ripple delivers a message over Nearby

The [integration branch](../PROGRESS.md) contains the F5–F15 components and tests. The flow below describes the **target runtime**. Mesh still needs the F1–F4 Android adapter, a coordinator for the portable components and app wiring. The [Mesh specification](AGENTS.md) defines the packet format and limits.

## Follow one message through three peers

In this example, phone A can reach phone C only through phone B. Each pair must verify its link. B forwards sealed bytes and never accepts the message on C’s behalf.

```mermaid
sequenceDiagram
    participant A as Phone A (sender)
    participant B as Phone B (relay)
    participant C as Phone C (recipient)
    A->>A: Persist sealed DATA in F9
    A->>B: DATA, message M, attempt 1
    Note over A: First completed write starts the F10 receipt timer
    B->>C: Forward DATA with one fewer hop
    C->>C: Verify and commit M once
    C--xB: First ACK lost
    A->>B: Retry M with attempt 2
    B->>C: Forward the new attempt
    C->>C: Recognize the committed sender and message ID
    C-->>B: Fresh protected ACK for M
    B-->>A: Route ACK back to A
    A->>A: Verify ACK and mark M delivered
```

Use this sequence as the first integration test with fake links, a controlled clock and test identity records. Assert that A stays in `AWAITING_ACK` after the first write. C must accept one copy and acknowledge the duplicate without creating another message. Only the matching verified receipt moves A to `DELIVERED`.

For a desktop question, replace C with Windows. The PC accepts only requests addressed to it and never relays. The request receipt confirms durable acceptance. The answer travels as new DATA with its own message ID and receipt for each part. See the [desktop handoff](../desktopApp/PROGRESS.md#which-windows-helper-to-use) before choosing a Windows executable.

## Connect the components

Keep the coordinator inside [Mesh common code](src/commonMain/kotlin/com/example/ripple/mesh). Serialize link events, timers and write completions. The following steps describe the adapters to build around the existing components.

| Stage | Existing code | Connection to add |
| --- | --- | --- |
| F1–F4 access and transport | [Debug trial](../playground/src/debug/kotlin/DesktopTrialActivity.kt) | Build the reusable Nearby client in `androidMain`. Android owns permission prompts and the foreground service. Implement `LinkPort` for each connection. |
| F5 verification | [PeerLinks](src/commonMain/kotlin/com/example/ripple/mesh/PeerLinks.kt) | Inject Security proofs through `LinkIdentity`. Accept application traffic only on active sessions. Bind the temporary endpoint to its verified neighbour. |
| F6 framing | [PacketCodec](src/commonMain/kotlin/com/example/ripple/mesh/PacketCodec.kt) | Pass one complete BYTES payload to `Session.receive`. It decodes the frame. Route only DATA and ACK. Handle control frames on the link. |
| F7 routing and F8 return paths | [MeshRouter](src/commonMain/kotlin/com/example/ripple/mesh/MeshRouter.kt) and [route hints](docs/return-paths.md) | Pass verified neighbours, ingress and a hint to `route`. Prefer a direct peer, then a usable hint, then eligible neighbours. Remember the incoming neighbour for returning ACKs. Learn a reusable destination hint only from a verified matching ACK. |
| F9 persistence and F10 receipts | [OutboxStore](docs/outbox.md) and [DeliveryReceiptCoordinator](docs/delivery-receipts.md) | Commit the sealed send before dispatch. Connect F10 to the store, destination acceptance and receipt verification. F10 schedules retries after 15, 30 and 60 seconds. |
| F11 temporary relay | [RelayQueue](docs/relay-queue.md) | Pin a held forwarding attempt with `setQueued`. Call `resume` when a link or capacity returns. Unpin on removal. Preserve the remaining hop budget. |
| F12 recovery | [PeerConnectionManager](src/commonMain/kotlin/com/example/ripple/mesh/PeerConnectionManager.kt) | On last-link loss, invalidate that peer’s hints. Pause F10 when isolated. Verify each replacement session before resuming eligible work. |
| F13 desktop | [DesktopEndpoint and trial](docs/f13.md) | Bind verified requests to a durable inbox. Choose one desktop job processor and outbox owner before enabling phone requests. |
| F14 traffic control | [OutboundTrafficController](src/commonMain/kotlin/com/example/ripple/mesh/OutboundTrafficController.kt) | Apply capacity and rate limits before transport submission. Release reservations after the terminal outcome. Keep control and ACK capacity available. |
| F15 measurement | [Benchmark and hardware matrix](docs/f15.md) | Replay the same workloads with F7, F8 and F10 connected. Keep the standalone simulation as a baseline. |

## Map Nearby events to a session

Use `P2P_CLUSTER` and `com.ripple.mesh` for advertising and discovery. Keep Google SDK types in the Android adapter. Discard callbacks from earlier sessions, even if Nearby reuses an endpoint ID.

For each outgoing F7 write, track the session, endpoint and Nearby payload ID. Send the encoded `Write.frame` unchanged through `PeerLinks.send`. The codec already deducted one hop. If the primary link fails, `PeerLinks` can retry the same bytes on another verified link.

Complete each transfer on immediate rejection, a terminal update or disconnect. Call `MeshRouter.complete` once after the logical write finishes. Report successful local writes to F10, which counts only the first success per round. If none succeed, call `onRoundFinishedWithoutWrite`.

Read incoming BYTES once in `onPayloadReceived`. Ignore the subsequent success callback for decoding. For local DATA, verify and durably accept before returning an ACK. For relayed DATA, preserve sealed bytes and let F7 apply the hop limit. Never ACK an ACK.

## Connect Android storage and Security

The [Android service](../androidApp/src/main/kotlin/com/example/ripple/service/MeshService.kt) accepts envelopes asynchronously. F10 expects a synchronous decision with 16-byte IDs and an expiry. Agree on ID conversion, deadline propagation and storage failures before connecting the two. Preserve duplicate keys through expiry. A failed commit must produce no ACK.

The [shared contracts](../shared/src/commonMain/kotlin/com/example/ripple/shared/Services.kt) cover basic sending and trust checks. Coordinate any shared changes with the app teams and update the fakes together. Keep identity checks in Security and transport decisions in Mesh.

## Agree on the desktop wire format

Compare the [v1 wire format](AGENTS.md#wire-format) with the [Python codec](../desktopApp/service/ripple_service/wire.py) using the same fixtures. Keep the desktop helper responsible for byte transport only.

| Decision | Mesh requirement |
| --- | --- |
| Identity and connection direction | Use a verified 16-byte PeerID. Agree on endpoint metadata and a deterministic initiator rule. The Python codec already uses 16-byte IDs. The older 8-byte desktop proposal needs reconciliation. |
| Authentication | Agree on Nearby token verification for an unattended PC and on the HELLO/AUTH exchange. Resolve empty AUTH handling. Kotlin accepts a zero-length body at the codec layer and Python rejects it. |
| Packets | Use DATA and ACK with four initial hops. Expect three hops left on the first link. Preserve the v1 length prefix. A maximum frame is 8,196 bytes including the prefix. |
| Retention | Wire lifetime is at most 600 seconds. A 24-hour desktop job or history record cannot extend an expired frame or ACK. Agree on application-level retry and duplicate handling for longer outages. |
| Replies | Send a reply as new DATA to the original sender, with its own message ID. Confirm Android can decode the sealed application payload. Keep AI and search outside Mesh. |

## Windows trial and fallback

Run the [F13 direct trial](docs/f13.md#running-the-direct-nearby-trial) first. Its current responder only answers Android PINGs. Use a separate bidirectional test for the full checklist below.

Record the phone model, Android and Play services versions, Windows build,
Bluetooth and Wi-Fi adapters, C++ commit, radio settings and results. Keep
private content and persistent IDs out of logs.

1. With internet disconnected and no shared network, discover, authenticate,
   exchange synthetic bytes in both directions and compare the received bytes.
2. Repeat with Wi-Fi switched off. Record permission or radio errors separately.
3. Leave range during a transfer, return, reconnect and verify a fresh session.
   Repeat with two phones connected to the PC.
4. After F5–F11 integration, force phone A → phone B → PC with no direct A–PC
   link. Confirm a verified receipt and a separately delivered reply.

If the helper cannot build or the direct link repeatedly fails the required
offline, two-way or reconnect checks, record the reproduction and coordinate
a direct BLE GATT adapter for the affected phone–PC link. Keep Nearby on
working phone links. Agree on service UUIDs, fragment layout, MTU handling
and reassembly limits before implementing either side. Repeat the same tests.
A routing or receipt failure after successful byte exchange belongs in the
mesh integration tests.

## Verification and references

Run the [branch checks](../PROGRESS.md#verification-at-the-merge) and record simulated and physical results separately.

- [Nearby strategies](https://developers.google.com/nearby/connections/strategies)
- [Android setup and permissions](https://developers.google.com/nearby/connections/android/get-started)
- [Connection authentication](https://developers.google.com/nearby/connections/android/manage-connections)
- [BYTES and transfer callbacks](https://developers.google.com/nearby/connections/android/exchange-data)
- [Google Nearby C++ build instructions](https://github.com/google/nearby/blob/main/connections/README.md)
