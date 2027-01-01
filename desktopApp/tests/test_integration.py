import asyncio
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ripple.assistant import Assistant
from ripple.service import Service
from ripple.transport import nearby
from ripple.wire import TrialCodec


class Integration(unittest.IsolatedAsyncioTestCase):
    async def test_subprocess_to_http(self):
        calls = []

        async def ollama(reader, writer):
            headers = (await reader.readuntil(b"\r\n\r\n")).decode().splitlines()
            size = next(
                int(h.split(":")[1]) for h in headers if h.lower().startswith("content-length:")
            )
            calls.append((headers[0], json.loads(await reader.readexactly(size))))
            writer.write(b'HTTP/1.0 200 OK\r\n\r\n{"message":{"content":"local response"}}')
            await writer.drain()
            writer.close()
            await writer.wait_closed()

        server = await asyncio.start_server(ollama, "127.0.0.1", 0)
        port = server.sockets[0].getsockname()[1]
        helper = Path(__file__).with_name("fake_helper.py")
        cfg = {
            "helper": str(helper),
            "workers": 1,
            "per_sender": 2,
            "waiting": 20,
            "model": "trial",
            "ollama": f"http://127.0.0.1:{port}",
            "search": {},
        }
        db = sqlite3.connect(":memory:")
        self.addCleanup(db.close)
        codec = TrialCodec(bytes([1]) * 16, {bytes([2]) * 16: bytes(range(32))}, db)
        ai = Assistant(cfg)
        service = Service(cfg, db, ai, codec, None)
        spawn = asyncio.create_subprocess_exec

        def start(path, node, **kwargs):
            return spawn(sys.executable, path, node, marker, **kwargs)

        async with server:
            await ai.warm()
            with (
                tempfile.TemporaryDirectory() as directory,
                patch("asyncio.create_subprocess_exec", start),
            ):
                marker = str(Path(directory) / "started")
                tasks = [
                    asyncio.create_task(nearby(cfg, service)),
                    asyncio.create_task(service.worker()),
                ]
                try:
                    async with asyncio.timeout(8):
                        while (
                            not db.execute("SELECT 1 FROM history").fetchone()
                            or db.execute("SELECT 1 FROM outbox WHERE kind=6").fetchone()
                        ):
                            await asyncio.sleep(0.02)
                finally:
                    for task in tasks:
                        task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][1]["messages"][0]["content"], "Reply with OK.")
        path, body = calls[1]
        self.assertEqual(path, "POST /api/chat HTTP/1.1")
        self.assertEqual(body["messages"][-1]["content"], "test question")
        self.assertEqual(body["options"], {"num_ctx": 4096, "num_predict": 400})
        self.assertEqual((body["stream"], body["think"], body["keep_alive"]), (False, False, -1))
