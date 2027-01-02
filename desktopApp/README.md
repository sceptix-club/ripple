# Ripple desktop service

Run the Python service from `desktopApp` independently of the Compose sample window.
The CLI works without a phone. The network mode is an encrypted interoperability
trial for synthetic traffic. The repository still needs the Mesh and Security
teams' production implementations and an enrolled AI contact on Android.

## Try local chat

Use Python 3.11+ with SQLite 3.35+ and a running Ollama server. In PowerShell:

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\python -m pip install -r requirements.txt
ollama pull qwen3:0.6b
.\.venv\Scripts\python -m ripple --ask "Why is the sky blue?"
.\.venv\Scripts\python -m ripple --ask "/web recent astronomy discoveries"
.\.venv\Scripts\python -m ripple --ask "/status"
.\.venv\Scripts\python -m ripple --ask "/reset"
```

Copy `desktop.toml` to `local.toml` for overrides and pass `--config local.toml`.
Use the same working directory for each follow-up. The CLI has a separate history.
Keep the Ollama URL on loopback. Plain chat runs locally. Only explicit `/web`
queries go to search providers. DDGS runs first, followed by the configured
SearXNG server (enable JSON responses there). An empty provider URL disables
SearXNG. Results expire after ten minutes. Search has a ten-second deadline. When both providers are enabled,
DDGS has six seconds before fallback. Status uses a two-second TCP reachability probe to 1.1.1.1 port 443,
which can report offline on restricted networks.

Use `python -m ripple --config local.toml --benchmark` for each candidate model
on the club GPU. Compare the 20 rows of latency, generation speed and loaded
VRAM. The small default is a starting point. Set the chosen model tag in config.

## Encrypted phone trial

1. Install Git, Visual Studio C++ build tools with Windows SDK, and Bazel 8.5.
   Run `.\nearby\build.ps1` to build the pinned Nearby source in a temporary
   checkout. The script aligns Abseil across dependencies and allows use of
   the upstream Connections router. It uses Windows SDK C++/WinRT headers,
   disables the optional Intel PIE SDK and supplies a local executor for
   the missing Windows scheduling dependency. The helper uses P2P_CLUSTER and
   `com.ripple.mesh`, advertises the full 32-hex-character ID, dials discovered
   peers and handles incoming connections. No shared Wi-Fi is required by the
   service. The Windows radio combinations need hardware validation.
2. Set a unique 16-byte node ID in `local.toml`. Add each trial sender and
   immediate relay to `[trial_peers]`. Each entry maps its 32-character hex ID
   to a different environment variable containing an independent random 32-byte
   hex secret. Provision each pair privately on both ends. Never use fixture
   keys. Keep state and keys together. Rotate trial keys before restoring or
   deleting the database, moving hosts or restarting a trial after 24 hours.
3. Validate with `python -m ripple --config local.toml --check`, then start
   `python -m ripple --config local.toml --trial`. Empty peer configuration
   fails closed. Run one service per state directory. SQLite stores questions,
   replies and counters locally, so restrict access. Rows for questions,
   history, deduplication and pending delivery expire after 24 hours. The
   rotating service log records IDs, timing and error classes only.
4. For BLE fallback set `transport = "ble"` and supply the Android GATT service,
   write and notification UUIDs. The PC scans as a central. Both sides must
   support four transfer ID bytes, zero-based index, total count and up to
   174 data bytes per fragment. Negotiate an MTU of 183 or more for full
   fragments. The Android peripheral is outside this module.

### Wire agreement still required

Use Mesh F6 big-endian DATA/ACK frames. Start with four hops, sending three
remaining on the first link. Each reconnect creates a fresh transmission with
a new attempt ID and counter for each pending reply. A wire transmission
lasts at most ten minutes. An ACK echoes the message ID and expires no later
than its incoming DATA packet, including after a restart. Only the addressed peer can clear
a reply. The desktop never forwards traffic.

For trial interoperability see `ripple/wire.py`, `tests/vectors.json` and
`tests/VerifyVectors.kt`. HELLO carries the peer ID, desktop flag and fresh
nonce. AUTH proves possession of the configured pair key over both HELLOs.
The trial binds immutable header fields to ChaCha20-Poly1305, uses directional
keys and an eight-byte little-endian counter, and checks a 64-packet replay
window. Receipts seal an empty body. Replace the trial adapter with the
agreed certificate, Noise session, Nearby verification and receipt contracts
before deployment. The current Android app can't negotiate this trial on
its own. Android's AI contact must use the enrolled desktop PeerID.

## Handoff for the person merging the team branches

The desktop application boundary is local Python code in `ripple/service.py`.
The integration test `test_merger_handoff_without_trial_keys` uses it without
the experimental codec. No external plaintext listener is exposed.

1. In the final app wiring, create `Service(config, db, Assistant(config))`
   with a dedicated SQLite connection on the asyncio thread. Run
   `service.run()` as a supervised task. Keep the trial database separate.
2. After Security verifies and decrypts a message for this node, call
   `service.accept(sender_id, DATA, message_id, utf8_bytes)`. Both IDs
   are 16 bytes. Only a true result authorizes a receipt from Mesh.
   Duplicates return true without scheduling another generation.
3. Read `service.pending_replies()` on startup, on reconnect and as new
   work completes. Each reply has a destination, stable message ID, UTF-8
   body and Unix expiry. Seal the body with Security and submit to Mesh.
   Keep the original message ID on retries and let Mesh manage wire attempts.
4. Only after an authenticated receipt from the destination, call
   `service.accept(destination, ACK, message_id, b"")`. Queue acceptance
   and link transfer success do not constitute delivery.

The final adapter between Kotlin and Python depends on the merged services.
Do not deploy `--trial` as the production identity layer. Check the peer ID,
authenticated header fields, handshake, receipt format and expiry semantics
against the final Mesh and Security contracts before enabling student traffic.

## Data and overload behavior

SQLite message bodies use AES-GCM with a separate local key. Windows uses
user-scoped DPAPI for that key. Unix development hosts use a mode-0600 file.
Peer IDs, counters, timestamps and delivery metadata remain visible locally.
Existing plaintext rows are migrated at startup. Protect historical backups
separately. Preserve `content.key` with the database and the service account.
If that key goes missing, restore the original before restarting. An existing
encrypted database cannot be recovered by generating a new key.
Use a dedicated state directory with restricted permissions. One background
consumer holds an OS lock. The CLI shares no peer conversation context.

The queue defaults to 20 waiting jobs, two unfinished jobs per sender and
one model worker. With multiple workers, follow-ups from a sender wait for
their previous answer while other senders can proceed. At the queue limits
the sender gets a busy reply. Separate
admission limits default to 12 new requests per sender per minute and
2,048 pending delivery slots, including space reserved for future answers.
At either hard limit, admission is refused without an ACK so a sender can
retry. Tune `per_minute` and `outbox_limit` using the club's traffic tests.
Trial ACKs release their slots at the original packet deadline. Upgrading
discards legacy ACKs that lack a verifiable deadline and preserves pending
answers. Deduplication still lasts 24 hours. The integrated app owns its
receipts independently. The trial retries pending replies after 15, 30 and
60 second intervals and replays in batches on reconnect. A crash during
inference can repeat computation, but the final reply and job removal commit
together. History retains up to six exchanges for at most 24 hours.

## Boot and recovery on Windows

Use an administrator-controlled installation directory readable by Local
Service. Provide that account with access to the Python environment, Ollama
executable and preloaded model directory (`OLLAMA_MODELS`). Set the trial
variables only in the installer's PowerShell process. The installer checks
the config and writes a machine-scope DPAPI blob under the restricted
`%ProgramData%\RippleTrial` directory so Local Service can read it. The
directory ACL is essential because machine-scope DPAPI alone does not
isolate users. Clear the temporary variables when finished. Avoid running a second Ollama server on the same port. From an
elevated PowerShell run `.\install.ps1 -Ollama 'C:\path\to\ollama.exe'`.
This registers two startup tasks, enables the Bluetooth service and disables
AC standby. Turn the Bluetooth radio on in Settings. Reboot and check both
tasks, the radio, and `%ProgramData%\RippleTrial\desktop.log`. The trial
restarts its helper with backoff. Task Scheduler restarts failed processes.

## Checks

From this directory run `python -m unittest discover -s tests -v`.
The integration test starts a fake helper subprocess and a loopback Ollama
HTTP server. For a separate JVM fixture check, run
`kotlinc tests/VerifyVectors.kt -include-runtime -d build/vectors.jar`
and `java -jar build/vectors.jar` with JDK 17+. From the repository root run
`./gradlew :desktopApp:classes`.

To check native scheduling on Linux, run `nearby/prepare.py` with Python
from the root of a disposable checkout of the revision in `nearby/build.ps1`.
The script edits that checkout. Run `bazel test //connections/ripple:executor_test`
there. The actual transport executable requires the Windows SDK.

On real hardware, first disable Wi-Fi and verify two-way byte transfer and
out-of-range reconnect. Then check a two-hop question, duplicate arrivals
through multiple phones, loss of all links during inference, reply delivery
when one returns, and offline plain chat plus the no-web-access prefix.
