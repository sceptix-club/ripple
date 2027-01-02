# Ripple: AI and Web Search (Desktop)

**Scope:** the Windows club PC joins the mesh over Google Nearby Connections, receives questions, answers them with a local model (with optional web search) and sends the answer back.

```
Phones  <-- Nearby -->  Any phone near the PC  <-- Nearby -->  PC [Nearby helper <-> Python service] --> Ollama / web search
```

## 1. Nearby helper (C++)

**Deliverable:** the PC connects to nearby phones as an ordinary mesh peer, with no shared Wi-Fi.

**Implementation**

- Small C++ program built on the Connections library in `google/nearby`, pinned to one commit.
- Advertises and discovers with `P2P_CLUSTER` and service ID `com.ripple.mesh`.
- Endpoint name is the PC's 8-byte node ID in hex.
- The PC uses the lowest node ID, so under the mesh rule it always requests the connection.
- It only moves bytes: connect, accept, send, receive, disconnect.
- Python starts it and exchanges one JSON object per line over stdin/stdout:
  - helper to Python: `connected`, `disconnected`, `received` (endpoint, base64 packet)
  - Python to helper: `send` (endpoint, base64 packet)
- Python restarts it if it exits; failed connections retry with increasing delays.

## 2. Packet codec and encryption

**Deliverable:** a Python codec and encryption layer compatible with the app.

**Implementation**

- Same header and field order as the mesh packet format; types `MESSAGE` and `ACK`.
- Each packet is one Nearby `BYTES` payload.
- Drop packets with an unknown version or type, or a wrong length.
- Payload is encrypted between the sender and the PC, so relay phones cannot read it.
- Shared test vectors for packets and encryption.

## 3. Message handling

**Deliverable:** each question is processed once, even if several phones deliver it.

**Implementation**

- Ignore packets not addressed to the PC. Do not relay.
- Store seen `messageId`s in SQLite for 24 hours and drop repeats.
- Save the question, send an `ACK`, then queue it.
- Commands:
  - plain text: ask the model
  - `/web <question>`: search first
  - `/reset`: clear context
  - `/status`: queue length and internet state, without calling the model

## 4. Request queue

**Deliverable:** many users can ask at once without overloading the GPU.

**Implementation**

- `asyncio` queue, first in first out, worker count in config (default 1).
- At most 20 waiting requests and 2 per sender.
- Over either limit, answer "Busy, try again later".
- Unfinished requests reload from SQLite after a restart.

## 5. Web search

**Deliverable:** `/web` answers use current results.

**Implementation**

- One search interface with two providers: `ddgs` first, SearXNG as fallback.
- Top 5 results, 10 s timeout, cached for 10 minutes.
- Pass only title, snippet and URL to the model. Do not fetch pages.
- The prompt marks results as data, not instructions.
- If both fail, answer without them and start with "(no web access)".

## 6. Conversation context

**Deliverable:** follow-up questions work.

**Implementation**

- SQLite history per sender.
- Send the system prompt (with today's date), the last 6 exchanges and the question.
- Drop the oldest exchanges first if the prompt is too long.
- Delete after 24 hours or on `/reset`.

## 7. Local AI response

**Deliverable:** fast, short answers generated on the PC.

**Implementation**

- Ollama `POST /api/chat`, `stream: false`, `think: false`.
- `num_ctx` 4096, `num_predict` 400, 120 s timeout.
- `keep_alive: -1` and a warm-up request at start.
- Model set in config, chosen by benchmarking on the club GPU: speed, GPU memory use and 20 fixed test questions.
- On error or timeout, answer with a short failure message.

## 8. Reply delivery

**Deliverable:** answers reach the sender even after nearby phones have left.

**Implementation**

- Reply is a `MESSAGE` with a new `messageId` and `ttl` 5.
- Start with `Re: <first 40 characters of the question>`.
- Cut at 3,500 bytes on a character boundary.
- Keep replies and ACKs in an SQLite outbox for up to 24 hours.
- Send to every connected phone, and again to each phone that connects.
- Delete a reply when its `ACK` arrives.

## 9. Running on Windows

**Deliverable:** the PC recovers after a reboot with nobody touching it.

**Implementation**

- Task Scheduler tasks start `ollama serve` and the service at boot, restarting on failure.
- Sleep disabled, Bluetooth on.
- One config file: node ID, model, limits, search providers.
- Rotating log with IDs, timings and errors, never message text.
- CLI mode: ask a question without a phone.

## 10. Interface to other teams

**Deliverable:** agreed contracts.

**Implementation**

- Mesh team: service ID, endpoint naming, connection rule and packet format; a reserved node ID for the PC.
- App team: the PC as a fixed "AI" contact and the commands in section 3.
- Identity team: encryption that works in Kotlin and Python. Plain text is for testing only.

## 11. Fallback: BLE link

**Deliverable:** the PC still reaches the mesh if the Nearby helper fails its first test.

**Implementation**

- Phones advertise a GATT service; the PC connects with `bleak`.
- The app adds a `GattTransport` behind the mesh `Transport` interface.
- Packets are split into chunks: `transferId` (4 bytes), `index` (1), `total` (1), data (up to 174 bytes).
- Sections 2 to 9 do not change.

## Tests

- First, with Wi-Fi off: the helper builds, connects to an Android phone, sends bytes both ways and reconnects after going out of range. Otherwise use section 11.
- Unit tests: codec, encryption, deduplication, queue limits, reply cutting.
- Verify the helper and local Ollama on real devices with an authenticated question, `ACK` and reply.
- Real hardware: a phone two hops away asks and gets the answer.
- Several phones connected at once: the question is answered once.
- All nearby phones leave during generation, one returns: the answer still arrives.
- Disconnect the internet: plain questions work and `/web` reports no web access.
