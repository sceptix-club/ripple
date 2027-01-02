# Ripple desktop handoff

## Current status

The CLI and Textual dashboard use local Ollama, SQLite and optional web search. The Windows helper supports manual Nearby pairing and link monitoring. **Phone AI and automatic startup remain disabled** pending authenticated sessions and delivery receipts. The Python service is separate from the existing Compose launcher.

## Which Windows helper to use

Both helpers use `com.ripple.mesh` and `P2P_CLUSTER`. The [Android trial](../playground/src/debug/kotlin/DesktopTrialActivity.kt) filters for the exact name `Ripple-F13`. It will skip the service helper, which advertises the configured node ID.

| | [F13 responder](../mesh/tools/f13/trial.cpp) | [Desktop service helper](helper/main.cc) |
| --- | --- | --- |
| Start with | [F13 build and trial instructions](../mesh/docs/f13.md#running-the-direct-nearby-trial) | [Windows setup](#windows-steps), then F2 in the dashboard or `uv run ripple nearby` |
| Nearby revision | `467b43c` (C API) | `57d15d4` (C++ API) |
| Pairing | Compare eight hex characters derived from the raw token | Enter the Nearby authentication digits from the phone |
| Result | Return a matching PONG for a synthetic PING | Report link events and byte counts to the monitor |

A successful trial demonstrates direct byte exchange for that pairing. The service helper still needs its own compatible Android peer and verification test.

## How a phone question would reach Ollama

The [planned mesh flow](../mesh/INTEGRATE_NEARBY.md#follow-one-message-through-three-peers) ends at the PC for a desktop question. The [CLI](service/ripple_service/__main__.py) currently stops `serve` before any phone processing. The monitor discards phone content.

1. The helper reports BYTES to [runtime.py](service/ripple_service/runtime.py). A Security adapter must authenticate the link and verify the envelope.
2. [delivery.py](service/ripple_service/delivery.py) and [jobs.py](service/ripple_service/jobs.py) must commit the job and its receipt together. A retry with the same sender and message ID must leave one job.
3. The worker asks Ollama. Only an explicit `/web` request may use search. The reply needs a new message ID and its own verified receipt.

The [Kotlin endpoint](../mesh/src/commonMain/kotlin/com/example/ripple/mesh/desktop/DesktopEndpoint.kt) and [JVM store](../mesh/src/jvmMain/kotlin/com/example/ripple/mesh/desktop/SqliteDesktopStore.kt) exercise a separate path. They have no bridge to the Python worker. The proposed approach keeps Python responsible for desktop jobs and uses the Kotlin endpoint for interoperability tests. Desktop and Mesh still need to agree on one job store and retry owner before enabling phone requests.

## Run locally

From desktopApp/service with uv installed

    uv sync --locked
    uv run ripple tui

F2 controls the Nearby helper, F3 focuses local input, F4 clears the view and Ctrl+Q quits. Use /reset to clear conversation context. Use /status for queue length and the result of the last search in this process. Only /web requests external search. See [the service README](service/README.md) for the command list.

## Implementation map

| Area | Current behavior |
| --- | --- |
| pyproject.toml and uv.lock | Python 3.14 project pin, separate Ruff dev group, locked dependencies and ripple entry point |
| config.py | Defaults from config.example.toml, operator overrides from config.toml or --config, optional --model override |
| ai.py | Local Ollama, dated prompt, bounded history, optional DDGS and configured SearXNG search, result cache and offline handling |
| jobs.py | SQLite WAL, deduplication by sender and message ID, bounded queue, per-sender serialization, restart recovery and history expiry |
| dashboard.py | Local worker and model status, helper lifecycle, temporary endpoint IDs and observed link traffic. Empty endpoint list until Nearby reports activity |
| helper.py and helper/main.cc | Supervised JSON-lines bridge, manual code verification, P2P_CLUSTER, com.ripple.mesh and BYTES callbacks. Monitoring discards received content after measuring length |
| wire.py and session.py | Mesh F6 v1 codec and ChaCha20-Poly1305 transport primitive. Enrollment and Noise identity verification remain separate work |
| runtime.py and delivery.py | Verified-link checks, durable outbox, receipt handling and retries. Requires a real Security adapter before use |
| windows/ | Locked setup and guarded startup task registration |

State lives in the service state directory by default. CLI and dashboard have separate databases. Question and answer fields are encrypted with a per-database key. Keep each database and its adjacent .key file together and restrict the directory to the operator account. Application logs exclude questions, replies and keys.

## Windows steps

Install uv, Git, Ollama, Visual Studio C++ tools, the Windows SDK with C++/WinRT and Bazel via Bazelisk. From the repository root in PowerShell

    ./desktopApp/windows/setup.ps1 -BuildHelper
    Set-Location desktopApp/service
    ollama list
    uv run --no-dev ripple tui

Set model to a downloaded local tag. Set node_id to the desktop's assigned 16-byte ID in hexadecimal before enabling Nearby. Neither a node ID nor an accepted link proves a peer's identity. Enter the phone's Nearby code only for a device you intend to pair.

The build uses google/nearby commit 57d15d4a602de38c0394baa936f1ed33c1cb240f. The preparation script substitutes Nearby's shared executor, relies on the SDK WinRT headers and removes optional Intel PIE channel selection. Windows compilation and radio performance remain unverified.

## Verification and open work

Run the following on macOS with the configured local model available

    RIPPLE_LIVE=1 uv run --locked python -m unittest discover -s tests -v
    uv run --locked ruff check .
    uv run --locked ruff format --check .

The earlier desktop-only run passed all ten tests, including a live Ollama request. The [merged branch run](../PROGRESS.md#verification-at-the-merge) passed nine tests and both Ruff checks. It skipped the live dashboard test because `RIPPLE_LIVE` was unset.

Next, compare Kotlin and Python frames against the [wire requirements](../mesh/INTEGRATE_NEARBY.md#agree-on-the-desktop-wire-format). Agree on the [receipt contract](../mesh/docs/delivery-receipts.md) with Security. Track Windows compilation, reconnects, two-hop delivery and startup in the [desktop plan](PLAN.md).
