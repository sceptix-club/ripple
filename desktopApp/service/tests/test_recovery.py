import asyncio
import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock

from cryptography.exceptions import InvalidTag

from ripple_service.jobs import Service
from ripple_service.storage import instance_lock


class Recovery(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "cli.sqlite"
        self.ai = AsyncMock()
        self.ai.answer.return_value = "private answer"

    def start(self):
        service = Service(self.path, {}, self.ai, clock=lambda: 100)
        self.addCleanup(service.db.close)
        return service

    async def test_migration_history_and_reset(self):
        old = sqlite3.connect(self.path)
        old.executescript("""
        CREATE TABLE jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, sender BLOB,
            mid BLOB, question TEXT, received INTEGER, state TEXT, answer TEXT,
            reply BLOB UNIQUE, history INTEGER DEFAULT 0, UNIQUE(sender,mid));
        INSERT INTO jobs VALUES (1,x'01',x'02','private question',90,'done','private answer',x'03',1);
        """)
        old.close()
        service = self.start()
        worker = asyncio.create_task(service.worker())
        try:
            async with asyncio.timeout(3):
                await service.ask(b"\x01", "follow up")
                self.ai.answer.assert_awaited_once_with(
                    "follow up", [("private question", "private answer")]
                )
                await service.ask(b"\x01", "/reset")
                await service.ask(b"\x01", "after reset")
                self.ai.answer.assert_awaited_with("after reset", [])
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        service.db.close()
        self.assertNotIn(b"private", self.path.read_bytes())
        self.assertNotIn(b"follow up", self.path.read_bytes())
        self.assertEqual(
            self.start()
            .rows("SELECT count(*) FROM jobs WHERE history=1")
            .fetchone()[0],
            1,
        )

    def test_key_loss_is_recoverable(self):
        service = self.start()
        service.accept(b"phone", bytes(16), "private question")
        service.db.close()
        path = self.path.with_suffix(".sqlite.key")
        backup = path.rename(path.with_suffix(".backup"))
        with self.assertRaises(FileNotFoundError):
            self.start()
        self.assertFalse(path.exists())
        backup.rename(path)
        self.assertEqual(self.start().waiting(), 1)

    def test_invalid_ciphertext_fails_closed(self):
        service = self.start()
        blob = service.storage.write(b"q", "private")
        with self.assertRaises(InvalidTag):
            service.storage.read(b"a", blob)

    def test_one_consumer_per_store(self):
        with (
            instance_lock(self.path),
            self.assertRaises(RuntimeError),
            instance_lock(self.path),
        ):
            self.fail("second consumer acquired the same database")
        with instance_lock(self.path):
            pass
