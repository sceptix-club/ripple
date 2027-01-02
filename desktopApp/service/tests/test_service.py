import asyncio
import secrets
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory

from ripple_service.ai import AI, OFFLINE, prompt
from ripple_service.config import DEFAULTS
from ripple_service.jobs import BUSY, Service, format_reply
from ripple_service.session import Session
from ripple_service.wire import Frame, Kind, decode, hello


class WireTests(unittest.TestCase):
    def test_fixed_frames(self):
        source, destination, message, attempt = (bytes([n]) * 16 for n in range(4))
        frame = Frame(
            Kind.DATA, b"hello", source, destination, message, attempt, 100, 700
        )
        self.assertEqual(
            decode(bytes.fromhex("00000006010301020304"), 100),
            Frame(Kind.PING, b"\1\2\3\4"),
        )
        raw = (
            bytes.fromhex("000000500106")
            + source
            + destination
            + message
            + attempt
            + bytes.fromhex("00000064000002bc03")
            + b"hello"
        )
        self.assertEqual(frame.encode(100), raw)
        self.assertEqual(decode(raw, 100), frame)
        self.assertEqual(len(hello(destination).encode(100)), 39)
        self.assertEqual(len(replace(frame, payload=bytes(8117)).encode(100)), 8196)
        for f in [
            replace(frame, payload=bytes(8118)),
            replace(frame, payload=b""),
            replace(frame, hops=4),
            replace(frame, expires=701),
            Frame(Kind.PONG, b"bad"),
            Frame(Kind.LEAVE, b"x"),
        ]:
            with self.assertRaises(ValueError):
                f.encode(100)
        for data in [
            raw[:-1],
            raw + b"x",
            raw[:4] + b"\2" + raw[5:],
            raw[:5] + b"\xff" + raw[6:],
        ]:
            with self.assertRaises(ValueError):
                decode(data, 100)
        for now in (39, 700):
            with self.assertRaises(ValueError):
                decode(raw, now)

    def test_session(self):
        a, b = secrets.token_bytes(32), secrets.token_bytes(32)
        tx = Session(a, b)
        rx = Session(b, a)
        packets = [tx.seal(b"hello", b"aad") for _ in range(70)]
        self.assertEqual(packets[1][:8], b"\1" + bytes(7))
        with self.assertRaises(ValueError):
            rx.open(packets[69], b"wrong")
        for n in (0, 69, 67):
            self.assertEqual(rx.open(packets[n], b"aad"), b"hello")
        for n in (67, 1):
            with self.assertRaises(ValueError):
                rx.open(packets[n], b"aad")
        tx.sent = 2**32
        with self.assertRaises(ValueError):
            tx.seal(b"", b"")

    def test_prompt_and_cut(self):
        messages = prompt("q", [(str(i), "a") for i in range(9)], [])
        self.assertEqual(messages[1]["content"], "3")
        self.assertEqual(len(prompt("q", [("long" * 1000, "a")], [])), 2)
        text = format_reply("🔥" * 60, "🔥" * 2000)
        self.assertLessEqual(len(text.encode()), 3500)
        self.assertGreater(len(text.encode()), 3496)
        self.assertTrue(format_reply("/web abc", OFFLINE + "ok").startswith(OFFLINE))


class StorageTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "service.sqlite"
        self.ai = AI(DEFAULTS)
        self.addAsyncCleanup(self.ai.client.aclose)
        self.service = Service(self.path, DEFAULTS, self.ai)
        self.addCleanup(lambda: self.service.db.close())

    async def test_durable_duplicate_detection(self):
        mid = secrets.token_bytes(16)
        job = self.service.accept(b"local", mid, "/reset")
        self.service.db.close()
        self.service = Service(self.path, DEFAULTS, self.ai)
        self.assertEqual(self.service.accept(b"local", mid, "/reset"), job)
        self.assertEqual(self.service.waiting(), 1)
        worker = asyncio.create_task(self.service.worker())
        try:
            await asyncio.wait_for(self.service.queue.join(), 5)
            self.assertEqual(self.service.waiting(), 0)
            self.assertEqual(
                self.service.rows("SELECT count(*) FROM jobs").fetchone()[0], 1
            )
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    async def test_admission_limits(self):
        for key in ("waiting", "per_sender"):
            with self.subTest(limit=key):
                cfg = DEFAULTS | {key: 1}
                service = Service(self.path.with_name(key + ".sqlite"), cfg, self.ai)
                try:
                    service.accept(b"local", secrets.token_bytes(16), "/reset")
                    self.assertTrue(
                        (await service.ask(b"local", "/reset")).endswith(BUSY)
                    )
                    self.assertEqual(service.waiting(), 1)
                finally:
                    service.db.close()

    async def test_local_status(self):
        reply = await self.service.ask(b"local", "/status")
        self.assertIn("Waiting: 0", reply)
        self.assertIsNone(self.ai.online)
