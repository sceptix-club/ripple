# Ripple integration progress

**2 January 2027 · `feat/mesh-desktop-integration` · code snapshot `17a2efc`**

The Android app, Playground and desktop launcher compile with the merged Mesh library. The Python service runs separately. **Phone-to-phone delivery and phone-to-desktop AI still need runtime integration.** The next milestone is a three-peer test that loses the first receipt and still delivers the message exactly once to the receiving app.

## What you can run

| Entry point | What it exercises | What remains open |
| --- | --- | --- |
| [Android debug app](androidApp/src/debug/kotlin/com/example/ripple/di/ServiceModule.kt) | App screens and local data with `FakeMeshService` | The [release wiring](androidApp/src/release/kotlin/com/example/ripple/di/ServiceModule.kt) uses `UnavailableMeshService`. Both builds need a real mesh adapter. |
| [Ripple Playground](README.md#android-playground) | Scripted trust, delivery and AI with sample data | No radio traffic from the starter screen |
| [Ripple F13 Trial](mesh/docs/f13.md#running-the-direct-nearby-trial) | Debug Android activity and dedicated Windows responder for a synthetic Nearby PING/PONG | Windows build and physical device results pending |
| [Desktop service](desktopApp/service/README.md) | Local Ollama chat, SQLite queue, optional `/web` and a Windows link monitor | Phone requests and automatic startup stay disabled pending authentication and verified receipts. |
| [Mesh tests](mesh/INTEGRATE_NEARBY.md) | Routing, recovery, receipts, queues, capacity limits and a JVM SQLite reopen test | The [F15 benchmark](mesh/docs/f15.md) models routing and receipts independently. |

## Merge record

The branch starts at Sceptix `main` (`7f8872a`). Each row records one local merge in order. The PR links identify the inputs, independent of their status on GitHub.

| Input | Source tip | Merge | Contribution |
| --- | --- | --- | --- |
| [#13](https://github.com/sceptix-club/ripple/pull/13) | `2be00af` | `f3e1e4c` | F8–F11 return paths, sender outbox contract, receipts and relay queue |
| [#16](https://github.com/sceptix-club/ripple/pull/16) | `fa8ab34` | `579d9bd` | F12 recovery and F14 traffic control, based on #13 |
| [#17](https://github.com/sceptix-club/ripple/pull/17) | `dbb46b4` | `9e46e7a` | F15 repeatable network simulations and hardware test matrix |
| [fix/neaby-integration](https://github.com/shravan-g-k/ripple/commit/810606934d5a1cfcd43d1d590948fc99b240415d) | `8106069` | `1ac052b` | Desktop Python service, dashboard, Windows helper and setup scripts |
| [#18](https://github.com/sceptix-club/ripple/pull/18) | `1050517` | `0acddeb` | F13 Kotlin endpoint, JVM SQLite store and Android/Windows trial |
| [#9](https://github.com/sceptix-club/ripple/pull/9) (draft at merge) | `7a0e08d` | `17a2efc` | F5–F7 peer verification, packet codec and routing |

## Integration checklist

Use the [Nearby integration guide](mesh/INTEGRATE_NEARBY.md) for the component connections. The transport trial and portable tests can proceed in parallel.

- [x] Merged the six inputs and verified the builds and component tests.
- [ ] Connect F5–F12 and F14 in a deterministic A → B → C test. Lose the first receipt, retry with a new attempt ID and assert one durable acceptance and one delivery confirmation. **(Mesh)**
- [ ] Implement F1–F4 in `mesh/src/androidMain`. Wire permissions and lifecycle in Android. Exchange synthetic bytes both ways on two offline phones and disconnect during a write. **(Mesh and Android)**
- [ ] Agree on which team will implement F9 storage per platform. Reopen the database and preserve the original deadline, attempt count and duplicate keys. **(Mesh, Android and Desktop)**
- [ ] Connect real link proofs, envelope verification and authenticated receipts. Reject failed proofs and issue no receipt after a failed commit. Verify ordinary phone messaging with the PC offline. **(Security and app teams)**
- [ ] Run the [F13 trial](mesh/docs/f13.md), then test the [desktop service helper](desktopApp/PROGRESS.md#which-windows-helper-to-use) separately. Agree on pairing and one owner for desktop jobs and retries. **(Desktop and Mesh)**
- [ ] Force the route phone A → phone B → Windows. Confirm one job, a verified receipt and an independently acknowledged reply. Repeat the [F15 workloads](mesh/docs/f15.md) with integrated routing and record hardware results. **(All teams)**

## Verification at the merge

The 1 January 2027 run passed Mesh assembly, Android and Playground debug builds, and Desktop JVM compilation. Mesh passed **169 JVM tests and 168 Android host tests**. Host tests run on the development machine. Neither Gradle target builds the Windows C++ executables.

Run from the repository root with the Android SDK configured.

```sh
./gradlew :mesh:assemble :mesh:jvmTest :mesh:testAndroidHostTest \
  :androidApp:assembleDebug :desktopApp:classes :playground:assembleDebug
```

The Python suite passed nine tests and skipped the live Ollama check. Ruff lint and formatting passed. Run the service checks separately with uv.

```sh
cd desktopApp/service
uv run --locked python -m unittest discover -s tests -v
uv run --locked ruff check .
uv run --locked ruff format --check .
```

For the optional model check, see [desktop verification](desktopApp/PROGRESS.md#verification-and-open-work). When recording a new run, include the commit, environment, pass and skip counts, and any physical devices used.
