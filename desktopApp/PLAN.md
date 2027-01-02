# Ripple desktop integration plan

See [PROGRESS.md](PROGRESS.md) for the implementation and verification record.

## 1. Local service on macOS and Windows

Run the Python service from [service/README.md](service/README.md). Verify the configured Ollama model, queue admission, history isolation, SQLite recovery and explicit /web requests. Benchmark the same questions on candidate local models on the club PC. Record latency, answer quality and peak GPU memory.

## 2. Windows Nearby connectivity

Build the pinned helper and use a desktop ID assigned by the team. Test discovery, manual token verification, connection and disconnection with an Android phone. Repeat with no shared router, Wi-Fi off, movement out of range and multiple devices. Record Windows build, radio adapters, Android and Play services versions, and helper commit.

If the direct link repeatedly fails, coordinate BLE UUIDs, MTU, fragment sizes and reassembly bounds with Mesh. Desktop owns the Windows adapter and Mesh owns Android GATT. Keep working phone links on Nearby.

## 3. Security and interoperability

Resolve the differences between [Desktop](AGENTS.md), [Mesh](../mesh/INTEGRATE_NEARBY.md) and [Security](../security/AGENTS.md) before enabling remote questions.

- Confirm verified 16-byte IDs, initiation direction, unattended Nearby verification, enrollment, Windows key storage and HELLO/AUTH exchange.
- Compare Kotlin and Python v1 length-prefixed DATA and ACK frames. The maximum is 8,196 bytes. The initial hop budget is four.
- Agree on immutable authenticated headers, receipt binding and session recovery. Agree how a fresh transmission identifies the original reply after the 600-second frame lifetime. Never extend expired frames to the application's 24-hour retention limit.
- Confirm Android's AI contact and command encoding. Implement the Security adapter and validate the service readiness check before startup registration.

## 4. Real delivery and deployment

Verify an authenticated phone question, one durable acceptance, a separate receipt and a reply. Repeat with two hops, duplicate paths, lost receipts, a disconnected relay during inference and a restarted PC. Verify local questions offline, /web failure handling, and ordinary phone messaging with the PC off. Register Windows startup tasks only once readiness succeeds. Check cold boot without login and restart after process failure.
