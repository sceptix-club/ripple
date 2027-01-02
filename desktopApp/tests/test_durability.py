import asyncio
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from cryptography.exceptions import InvalidTag

from ripple.assistant import Assistant, messages
from ripple.config import validate
from ripple.service import Service
from ripple.wire import ACK, DATA, HEADER, TrialCodec

PC = bytes([1]) * 16
PHONE = bytes([2]) * 16
MID = bytes([3]) * 16
KEY = bytes(range(32))
CONFIG = {
    "workers": 1,
    "waiting": 20,
    "per_sender": 2,
    "search": {},
    "ollama": "http://localhost:11434",
    "model": "model",
}


class Durability(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.file = Path(temp.name) / "desktop.sqlite"
        mobile = sqlite3.connect(":memory:")
        self.addCleanup(mobile.close)
        self.phone = TrialCodec(PHONE, {PC: KEY}, mobile)
        self.ai = AsyncMock()
        self.ai.answer.return_value = "synthetic answer"
        self.sent = []
        self.restart()

    def restart(self, **limits):
        if hasattr(self, "db"):
            self.db.close()
        self.db = sqlite3.connect(self.file)
        self.addCleanup(self.db.close)
        pc = TrialCodec(PC, {PHONE: KEY}, self.db)
        self.service = Service(
            CONFIG | limits, self.db, self.ai, pc, lambda _, p: self.sent.append(p)
        )
        # Start after link authentication. Handshake coverage lives in test_service.
        self.service.links["a"] = (None, None)
        self.service.active.add("a")

    def deliver(self, frame):
        self.service.receive("a", frame)

    def test_failed_admission_does_not_consume_counter(self):
        packet = self.phone.encode(PC, DATA, MID, b"question")
        self.db.execute("""CREATE TEMP TRIGGER fail_job BEFORE INSERT ON jobs
            BEGIN SELECT RAISE(ABORT,'interrupted'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.deliver(packet)
        self.assertFalse(self.sent)
        self.restart()
        self.assertFalse(self.db.execute("SELECT * FROM seen").fetchall())
        self.deliver(packet)
        self.assertEqual(self.phone.decode(self.sent[-1]), (PC, ACK, MID, b""))
        self.restart()
        self.deliver(packet)
        self.assertEqual(self.service.queue.qsize(), 1)
        self.assertEqual(len(self.sent), 1)

    def test_disk_contents_and_recovery(self):
        packet = self.phone.encode(PC, DATA, MID, b"synthetic secret")
        self.deliver(packet)
        self.assertNotIn(b"synthetic secret", self.file.read_bytes())
        self.restart()
        asyncio.run(self.service.process(*self.service.queue.get_nowait()))
        self.restart()
        self.assertEqual(self.service.history(PHONE), [("synthetic secret", "synthetic answer")])
        for marker in (b"synthetic secret", b"synthetic answer"):
            self.assertNotIn(marker, self.file.read_bytes())
        self.assertTrue(self.service.queue.empty())
        if os.name != "nt":
            self.assertEqual(self.file.with_name("content.key").stat().st_mode & 0o777, 0o600)

    def test_wrong_storage_key_fails_closed(self):
        key_path = self.file.with_name("content.key")
        other = self.file.parent / "other"
        other.mkdir()
        from ripple.storage import storage_key

        storage_key(other, create=True)
        key_path.write_bytes((other / "content.key").read_bytes())
        with self.assertRaises(InvalidTag):
            self.restart()

    def test_missing_key_does_not_generate_a_replacement(self):
        key_path = self.file.with_name("content.key")
        backup = self.file.with_name("backup.key")
        self.deliver(self.phone.encode(PC, DATA, MID, b"original"))
        key_path.rename(backup)
        with self.assertRaises(FileNotFoundError):
            self.restart()
        self.assertFalse(key_path.exists())
        backup.rename(key_path)
        self.restart()
        self.assertEqual(self.service.queue.qsize(), 1)

    def test_ack_deadline_survives_reconnect_and_restart(self):
        with patch("time.time", return_value=1590):
            self.deliver(self.phone.encode(PC, DATA, MID, b"question", now=1000))
            self.assertEqual(HEADER.unpack_from(self.sent[-1])[-2], 1600)
            self.restart()
            self.service.replays["a"] = [(PHONE, ACK, MID)]
            self.service.replay("a")
            self.assertEqual(len(self.sent), 2)
            self.assertEqual(HEADER.unpack_from(self.sent[-1])[-2], 1600)
        with patch("time.time", return_value=1600):
            self.service.replays["a"] = [(PHONE, ACK, MID)]
            self.service.replay("a")
            self.assertEqual(len(self.sent), 2)
            self.service.expire()
            self.assertEqual(self.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 0)
            self.deliver(self.phone.encode(PC, DATA, MID, b"question"))
            self.assertEqual(self.phone.decode(self.sent[-1]), (PC, ACK, MID, b""))
            self.assertEqual(self.service.queue.qsize(), 1)

    def test_upgrade_discards_only_legacy_receipts_without_deadlines(self):
        self.deliver(self.phone.encode(PC, DATA, MID, b"question"))
        asyncio.run(self.service.process(*self.service.queue.get_nowait()))
        self.db.execute("ALTER TABLE outbox DROP COLUMN deadline")
        self.restart()
        self.assertEqual(self.db.execute("SELECT kind FROM outbox").fetchall(), [(DATA,)])
        self.assertEqual(len(list(self.service.pending_replies())), 1)

    def test_migrate_old_database(self):
        self.db.execute("DROP TABLE protection")
        with self.db:
            self.db.execute(
                "INSERT INTO jobs VALUES(?,?,?,CAST(strftime('%s','now') AS INTEGER),1)",
                (PHONE, MID, "prior question"),
            )
            self.db.execute(
                "INSERT INTO history VALUES(?,?,?,CAST(strftime('%s','now') AS INTEGER))",
                (PHONE, "prior question", "older answer"),
            )
            self.db.execute(
                "INSERT INTO outbox(peer,kind,mid,data,at) VALUES(?,?,?, ?,CAST(strftime('%s','now') AS INTEGER))",
                (PHONE, DATA, MID, b"older answer"),
            )
        self.restart()
        self.assertEqual(self.service.history(PHONE), [("prior question", "older answer")])
        self.assertEqual(self.service.queue.qsize(), 1)
        for marker in (b"prior question", b"older answer"):
            self.assertNotIn(marker, self.file.read_bytes())

    def test_hundred_question_burst(self):
        for n in range(100):
            self.deliver(self.phone.encode(PC, DATA, n.to_bytes(16, "big"), b"burst"))
        self.assertEqual(self.service.queue.qsize(), 2)
        self.assertEqual(self.db.execute("SELECT count(*) FROM seen").fetchone()[0], 12)
        self.assertEqual(self.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 22)
        self.restart()
        self.assertFalse(self.service.accept(PHONE, DATA, MID, b"throttled"))

    def test_capacity_reserves_reply_space(self):
        self.restart(outbox_limit=2)
        self.deliver(self.phone.encode(PC, DATA, MID, b"first"))
        second = self.phone.encode(PC, DATA, PC, b"second")
        self.deliver(second)
        self.assertEqual(len(self.sent), 1)
        asyncio.run(self.service.process(*self.service.queue.get_nowait()))
        self.assertEqual(self.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 2)
        self.db.execute("UPDATE outbox SET at=0")
        self.service.expire()
        self.deliver(second)
        self.assertEqual(self.phone.decode(self.sent[-1]), (PC, ACK, PC, b""))

    def test_retry_budget_and_ack(self):
        self.deliver(self.phone.encode(PC, DATA, MID, b"first"))
        asyncio.run(self.service.process(*self.service.queue.get_nowait()))
        _, _, rid, reply = self.phone.decode(self.sent.pop())
        self.sent.clear()
        for attempt in range(4):
            self.restart()
            with self.db:
                self.db.execute("UPDATE retries SET due=0")
            self.service.retry_due()
            if attempt < 3:
                self.assertEqual(self.phone.decode(self.sent[-1]), (PC, DATA, rid, reply))
        self.assertEqual(len(set(self.sent)), 3)
        self.deliver(self.phone.encode(PC, ACK, rid, b""))
        self.assertFalse(self.db.execute("SELECT * FROM retries").fetchall())

    def test_large_prompt_and_oversized_query(self):
        result = {"title": "example", "url": "https://example.com", "snippet": "🌊" * 200}
        prompt = messages([("old" * 900, "x")], "a" * 3000, [result] * 5)
        self.assertLessEqual(sum(len(item["content"].encode()) for item in prompt), 3500)
        self.assertTrue(prompt[-1]["content"].startswith("a" * 3000))
        ai = Assistant(CONFIG)
        ai.chat = AsyncMock()
        ai.search.find = AsyncMock()
        asyncio.run(ai.answer("/web " + "a" * 4000, []))
        ai.chat.assert_not_called()
        ai.search.find.assert_not_called()

    def test_config_guards(self):
        validate(CONFIG)
        for override in (
            {"workers": 0},
            {"waiting": 21},
            {"per_sender": 3},
            {"per_minute": -1},
            {"ollama": "https://remote.example.org"},
        ):
            with self.assertRaises(ValueError):
                validate(CONFIG | override)

    def test_merger_handoff_without_trial_keys(self):
        async def run():
            service = Service(CONFIG, self.db, self.ai)
            task = asyncio.create_task(service.run())
            try:
                self.assertTrue(service.accept(PHONE, DATA, MID, b"via app"))
                self.assertTrue(service.accept(PHONE, DATA, MID, b"via app"))
                await asyncio.wait_for(service.queue.join(), 2)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            self.ai.answer.assert_awaited_once()
            (reply,) = service.pending_replies()
            self.assertEqual(reply.destination, PHONE)
            self.assertEqual(reply.body, b"Re: via app\nsynthetic answer")
            self.assertNotEqual(reply.message_id, MID)
            self.assertEqual(
                self.db.execute("SELECT count(*) FROM outbox WHERE kind=7").fetchone()[0], 0
            )
            # A submission or a receipt for a different recipient cannot delete it.
            self.assertTrue(service.accept(PC, ACK, reply.message_id, b""))
            self.assertEqual(list(service.pending_replies()), [reply])
            self.assertFalse(service.accept(PHONE, ACK, reply.message_id, b"bad"))
            self.assertTrue(service.accept(PHONE, ACK, reply.message_id, b""))
            self.assertFalse(list(service.pending_replies()))

        asyncio.run(run())

    def test_single_consumer_lock(self):
        from ripple.storage import instance_lock

        with (
            instance_lock(self.file.parent),
            self.assertRaises(RuntimeError),
            instance_lock(self.file.parent),
        ):
            self.fail("Two workers acquired the same lock")
        with instance_lock(self.file.parent):
            pass
