# Ripple desktop service

Run these commands from `desktopApp/service` on macOS or Windows with uv installed. The first sync needs internet access to obtain Python and dependencies. The project selects Python 3.14. No shell activation is required.

```sh
uv sync --locked
uv run ripple tui
```

Questions you type go to local Ollama. For local inference, run Ollama and choose a downloaded local model from `ollama list`. Use `--model` or set `model` in `config.toml`. Only `/web` requests search providers.

| Command | Purpose |
| --- | --- |
| `uv run ripple tui` | Open the dashboard and optionally start the Nearby monitor with F2 |
| `uv run ripple chat` | Start the interactive console |
| `uv run ripple ask "/status"` | Read local queue status |
| `uv run ripple benchmark` | Run the configured benchmark |
| `uv run ripple nearby` | Monitor live Nearby links with the Windows helper |
| `uv run --offline --no-sync ripple tui` | Run from an already synced environment without package downloads |

The offline flag applies to uv. It does not disable the application's explicit web searches. Production phone processing remains disabled until the Security adapter is available.

## Local history

The first run migrates existing SQLite questions and answers to AES-GCM. Back up the state directory before upgrading. Each database needs its adjacent `.sqlite.key` file. Windows protects the key with the current user's DPAPI credentials. On other platforms the key file must be accessible only to its owner. Keep the state directory private because IDs, timestamps and queue status remain visible.

If a key goes missing, restore it from the matching backup under the same account. The service refuses to replace a missing key for an encrypted database. Only one process may use each database at a time.

## Nearby

Set `node_id` in `config.toml` to the assigned desktop ID (32 hex characters). Leave it empty for local AI only. If upgrading from an older configuration, remove the two obsolete packet settings or start with the current `config.example.toml` and carry over your local settings. Do not copy a placeholder ID.

Start the Windows helper with F2 or `uv run ripple nearby`. Enter the code from the phone to confirm pairing. The dashboard reports temporary Nearby endpoint IDs and payload byte counts from the helper. Pairing does not authenticate a Ripple identity. The monitor never sends application payloads or forwards phone content to the model. No devices appear until the helper reports them.

## Delivery recovery

If every link reports failure, the desktop waits 15 seconds before trying again. Only successful writes count toward the four-send budget. The original frame and its receipts expire within 600 seconds. If every submission failed, the desktop can seal the existing answer with a fresh message ID on a verified link until the job expires. A successful write or missing callback prevents automatic reissue after expiry. Older databases without callback records are treated as uncertain.

## Development

```sh
uv lock --check
uv run --locked python -m unittest discover -s tests -v
uv run --locked ruff check .
uv run --locked ruff format --check .
uv build
```

To independently check the Python DATA and ACK fixtures on JDK 17+ with Kotlin installed, run these commands from this directory. The fixtures use synthetic transport keys and associated data.

```sh
kotlinc tests/VerifyVectors.kt -include-runtime -d dist/vectors.jar
java -jar dist/vectors.jar
```

For the live dashboard check, start Ollama with the configured model available and set `RIPPLE_LIVE=1` before running the test suite. This sends a question to the local model and uses an isolated on-disk SQLite database. Other checks can run offline.

Use `uv add` for runtime dependencies and `uv add --dev` for development tools. Commit `pyproject.toml` and `uv.lock` together. Use `uv sync --locked --no-dev` for a runtime environment. Use `uv run --no-dev` to keep development tools out of that environment.

The editable checkout uses the service directory for config, benchmark and state paths. A standalone wheel includes the default settings, benchmark and stylesheet. Its writable directory is `~/.ripple`. The Windows C++ helper is built separately.

See [the desktop handoff](../PROGRESS.md) for Windows setup and integration status.
