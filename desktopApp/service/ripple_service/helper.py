"""Supervised Nearby child. Manual pairing and live link monitoring."""

import asyncio
import base64
import json
import logging
import secrets
import time

from .config import DEFAULTS
from .wire import MAX_FRAME

log = logging.getLogger(__name__)


def send(endpoint, raw, attempt):
    if not 1 <= len(raw) <= MAX_FRAME:
        raise ValueError("payload size")
    return {
        "type": "send",
        "endpoint": endpoint,
        "packet": base64.b64encode(raw).decode(),
        "attempt": attempt.hex(),
    }


async def supervise(command, handler, *, on_start=None):
    config = getattr(handler, "config", DEFAULTS)
    delay = 1
    while True:
        child = None
        started = time.monotonic()
        try:
            child = await asyncio.create_subprocess_exec(
                *command,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=16384,
            )
            if on_start:
                on_start()
            tick = time.monotonic() + 1
            while True:
                try:
                    line = await asyncio.wait_for(
                        child.stdout.readline(), timeout=max(0, tick - time.monotonic())
                    )
                except TimeoutError:
                    tick = time.monotonic() + 1
                    line = b'{"type":"tick","endpoint":""}'
                if not line:
                    break
                try:
                    event = json.loads(line)
                    if not isinstance(event, dict) or not isinstance(
                        event.get("endpoint"), str
                    ):
                        continue
                    if event.get("type") == "received":
                        event["raw"] = base64.b64decode(event["packet"], validate=True)
                        if not 1 <= len(event["raw"]) <= MAX_FRAME:
                            continue
                except (KeyError, ValueError, TypeError):
                    log.warning("bad helper event")
                    continue
                for message in await handler(event):
                    child.stdin.write(json.dumps(message).encode() + b"\n")
                    await child.stdin.drain()
        except (OSError, ValueError):
            log.warning("helper unavailable")
        finally:
            if child and child.returncode is None:
                child.kill()
                await child.wait()
        await handler({"type": "stopped", "endpoint": ""})
        if time.monotonic() - started > config["retry_reset_s"]:
            delay = 1
        await asyncio.sleep(delay)
        delay = min(config["retry_max_s"], delay * 2)


class NearbyMonitor:
    def __init__(self, config=DEFAULTS):
        self.config = config
        self.reset()

    def reset(self):
        self.candidates = {}
        self.active = set()
        self.rejected = set()

    async def __call__(self, event):
        kind = event.get("type")
        endpoint = event["endpoint"]
        now = time.monotonic()
        if kind == "radio_error":
            await self.exchange(event)
            raise OSError("radio failed")
        if kind == "stopped":
            self.reset()
        if kind == "lost":
            self.candidates.pop(endpoint, None)
        if kind == "found":
            self.candidates.setdefault(endpoint, (now, 1))
        if kind in ("initiated", "connected"):
            self.active.add(endpoint)
        if kind == "disconnected":
            self.active.discard(endpoint)
            if endpoint in self.candidates:
                _, delay = self.candidates[endpoint]
                self.candidates[endpoint] = (
                    now + delay,
                    min(self.config["retry_max_s"], 2 * delay),
                )
        if kind == "tick":
            for peer, (due, delay) in self.candidates.items():
                if due <= now and peer not in self.active and peer not in self.rejected:
                    self.candidates[peer] = (now + self.config["pair_timeout_s"], delay)
                    return [{"type": "connect", "endpoint": peer}]
            return []
        messages = await self.exchange(event)
        if messages and messages[0]["type"] == "reject":
            self.rejected.add(endpoint)
            self.active.discard(endpoint)
        return messages

    async def exchange(self, event):
        kind = event.get("type")
        endpoint = event["endpoint"]
        self.observe(event)
        if kind == "initiated":
            token = str(event.get("token", ""))
            if token and token.isascii() and token.isdigit():
                typed = await self.read_code(endpoint)
                if secrets.compare_digest(typed.strip().encode(), token.encode()):
                    return [{"type": "accept", "endpoint": endpoint, "token": token}]
            return [{"type": "reject", "endpoint": endpoint}]
        return []

    async def read_code(self, endpoint):
        return await asyncio.to_thread(
            input,
            "Enter the matching Nearby code shown on the phone, or Enter to reject: ",
        )

    def observe(self, event):
        kind = event.get("type")
        print(kind, repr(event["endpoint"]), flush=True)
        if kind == "received":
            print("Received bytes", len(event["raw"]), flush=True)
        if kind == "radio_error":
            print("Nearby radio setup failed. Check Bluetooth and Wi-Fi.", flush=True)
