"""Exercise the desktop endpoint with simulated links and identity decisions."""

import asyncio
import base64
import sqlite3
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import AsyncMock, Mock

from ripple_service.jobs import Service
from ripple_service.runtime import Endpoint
from ripple_service.wire import Frame, Kind, decode

PC = b"d" * 16
PHONE = b"p" * 16
QUESTION = Frame(Kind.DATA, b"sealed", PHONE, PC, b"q" * 16, b"a" * 16, 100, 700)


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "phone.sqlite"
        self.now = 100
        self.ai = AsyncMock()
        self.ai.answer.return_value = "answer"
        self.security = Mock()
        self.security.verified.return_value = True
        self.security.verified_question.return_value = "hello"
        self.security.receipt.return_value = b"receipt"
        self.security.seal_reply.return_value = b"sealed reply"
        self.security.verified_receipt.return_value = True
        self.security.link_commands.return_value = []
        self.start()

    def start(self):
        self.service = Service(self.path, {}, self.ai, clock=lambda: self.now)
        self.addCleanup(self.service.db.close)
        self.endpoint = Endpoint(self.service, PC, self.security)
        self.endpoint.links.update(("a", "b"))

    async def event(self, kind, peer="a", **fields):
        return await self.endpoint({"type": kind, "endpoint": peer, **fields})

    async def receive(self, frame=QUESTION, peer="a"):
        return await self.event("received", peer, raw=frame.encode(self.now))

    def unpack(self, cmd):
        return decode(base64.b64decode(cmd["packet"]), self.now)

    async def drain(self):
        worker = asyncio.create_task(self.service.worker())
        try:
            await asyncio.wait_for(self.service.queue.join(), 2)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)

    async def test_duplicate_question_late_write_and_verified_reply(self):
        first = await self.receive()
        self.assertEqual({c["endpoint"] for c in first}, {"a", "b"})
        ack = self.unpack(first[0])
        self.assertEqual(
            (ack.kind, ack.message, ack.expires), (Kind.ACK, QUESTION.message, 700)
        )
        second = await self.receive(replace(QUESTION, attempt=b"x" * 16), "b")
        self.assertNotEqual(first[0]["attempt"], second[0]["attempt"])
        await self.event("written", first[0]["endpoint"], attempt=first[0]["attempt"])
        self.assertEqual(
            self.service.rows("SELECT count(*) FROM outbox").fetchone()[0], 1
        )
        await self.event("written", second[0]["endpoint"], attempt=second[0]["attempt"])
        await self.drain()
        self.ai.answer.assert_awaited_once_with("hello", [])
        replies = await self.event("tick")
        self.assertEqual(len(replies), 2)
        data = self.unpack(replies[0])
        self.assertNotEqual(data.message, QUESTION.message)
        self.security.seal_reply.assert_called_once_with(
            PHONE, data.message, 100, 700, "Re: hello\nanswer"
        )
        for cmd in replies:
            await self.event("written", cmd["endpoint"], attempt=cmd["attempt"])
        self.assertEqual(self.service.rows("SELECT sends FROM outbox").fetchone()[0], 1)
        receipt = replace(QUESTION, kind=Kind.ACK, message=data.message)
        await self.receive(replace(receipt, source=b"x" * 16))
        self.security.verified_receipt.assert_not_called()
        self.security.verified_receipt.return_value = False
        await self.receive(receipt)
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "sent"
        )
        self.security.verified_receipt.return_value = True
        self.now += 15
        self.assertEqual(len(await self.event("tick")), 2)
        await self.receive(receipt)
        self.assertFalse(self.endpoint.rounds)
        self.assertFalse(self.endpoint.delivery.pending)
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "done"
        )
        self.assertIsNone(self.service.rows("SELECT 1 FROM outbox").fetchone())

    async def test_restart_without_links_and_reconnect(self):
        await self.receive()
        await self.event("stopped")
        await self.drain()
        self.assertFalse(await self.event("tick"))
        self.service.db.close()
        self.now = 800
        self.start()
        self.endpoint.links = {"replacement"}
        commands = await self.event("tick")
        self.assertEqual(len(commands), 1)
        data = self.unpack(commands[0])
        self.assertEqual(
            (data.kind, data.destination, data.expires), (Kind.DATA, PHONE, 1400)
        )
        self.ai.answer.assert_awaited_once()

    async def test_retry_budget_and_deadline(self):
        await self.receive()
        await self.drain()
        attempts = set()
        for now in [100, 115, 145, 205]:
            self.now = now
            commands = await self.event("tick")
            cmd = next(c for c in commands if self.unpack(c).kind == Kind.DATA)
            attempts.add(cmd["attempt"])
            await self.event("written", cmd["endpoint"], attempt=cmd["attempt"])
            self.assertFalse(await self.event("tick"))
        self.assertEqual(len(attempts), 4)
        self.service.db.close()
        self.start()
        self.now = 699
        self.assertFalse(
            any(self.unpack(c).kind == Kind.DATA for c in await self.event("tick"))
        )
        self.now = 700
        self.assertFalse(await self.event("tick"))
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "unconfirmed"
        )

    async def test_full_outbox_no_partial_acceptance(self):
        self.service.config["outbox_entries"] = 1
        await self.receive()
        self.assertFalse(await self.receive(replace(QUESTION, message=b"2" * 16)))
        self.assertEqual(self.service.waiting(), 1)
        self.assertEqual(
            self.service.rows("SELECT count(*) FROM outbox").fetchone()[0], 1
        )

    async def test_failed_receipt_insert_rolls_back_job(self):
        self.service.rows("""CREATE TRIGGER failure BEFORE INSERT ON outbox
        BEGIN SELECT raise(ABORT,'disk error'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            await self.receive()
        self.assertEqual(self.service.waiting(), 0)
        self.assertFalse(self.endpoint.delivery.pending)
        self.service.rows("DROP TRIGGER failure")
        self.assertTrue(await self.receive())

    async def test_relay_cannot_submit_unverified_questions(self):
        self.assertFalse(await self.receive(replace(QUESTION, destination=b"x" * 16)))
        self.security.verified_question.assert_not_called()
        self.security.verified_question.side_effect = ValueError
        with self.assertLogs("ripple_service.runtime", level="WARNING"):
            self.assertFalse(await self.receive())
        self.assertIn("a", self.endpoint.links)
        self.security.verified.return_value = False
        with self.assertLogs("ripple_service.runtime", level="WARNING"):
            self.assertEqual(
                await self.receive(), [{"type": "disconnect", "endpoint": "a"}]
            )
        self.assertEqual(self.service.waiting(), 0)

    async def test_multiple_senders_and_overload(self):
        # Two requests per sender fill the queue. A duplicate must not consume a slot.
        for sender in range(10):
            for mid in range(2):
                frame = replace(
                    QUESTION, source=bytes([sender]) * 16, message=bytes([mid]) * 16
                )
                await self.receive(frame)
                await self.receive(frame, "b")
        self.assertEqual(self.service.waiting(), 20)
        await self.receive(QUESTION)
        self.assertEqual(self.service.waiting(), 20)
        self.assertTrue(
            self.security.seal_reply.call_args.args[-1].endswith(
                "Busy, try again later"
            )
        )
        workers = [asyncio.create_task(self.service.worker()) for _ in range(4)]
        try:
            await asyncio.wait_for(self.service.queue.join(), 3)
        finally:
            for worker in workers:
                worker.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
        self.assertEqual(self.ai.answer.await_count, 20)
        histories = [call.args[1] for call in self.ai.answer.await_args_list]
        self.assertEqual(histories.count([]), 10)
        self.assertEqual(histories.count([("hello", "answer")]), 10)

    async def test_recovery_of_interrupted_inference(self):
        await self.receive()
        entered = asyncio.Event()

        async def blocked(*args):
            entered.set()
            await asyncio.Future()

        self.ai.answer.side_effect = blocked
        worker = asyncio.create_task(self.service.worker())
        try:
            await asyncio.wait_for(entered.wait(), 2)
        finally:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        self.service.db.close()
        self.ai.answer.side_effect = None
        self.start()
        await self.receive()
        await self.drain()
        self.assertEqual(
            self.service.rows(
                "SELECT count(*) FROM jobs WHERE state='ready'"
            ).fetchone()[0],
            1,
        )
        self.assertEqual(self.service.waiting(), 0)

    async def test_failed_round_waits_across_restart_without_spending_send(self):
        commands = await self.receive()
        await self.drain()
        commands += await self.event("tick")
        self.assertEqual(len(commands), 4)
        for cmd in commands:
            self.assertFalse(
                await self.event("failed", cmd["endpoint"], attempt=cmd["attempt"])
            )
        self.assertFalse(await self.receive())
        self.service.db.close()
        self.start()
        self.now = 114
        self.assertFalse(await self.event("tick"))
        self.now = 115
        retried = await self.event("tick")
        self.assertEqual(len(retried), 4)
        self.assertFalse(
            {c["attempt"] for c in commands} & {c["attempt"] for c in retried}
        )
        self.assertEqual(
            self.service.rows("SELECT sum(sends) FROM outbox").fetchone()[0], 0
        )
        for cmd in retried:
            await self.event("written", cmd["endpoint"], attempt=cmd["attempt"])
        self.assertEqual(
            tuple(self.service.rows("SELECT sends,due FROM outbox").fetchone()),
            (1, 130),
        )

    async def test_partial_failure_does_not_delay_other_link(self):
        first, second = await self.receive()
        self.assertFalse(
            await self.event("failed", first["endpoint"], attempt=first["attempt"])
        )
        self.assertFalse(
            await self.event("written", second["endpoint"], attempt=second["attempt"])
        )
        self.assertIsNone(self.service.rows("SELECT 1 FROM outbox").fetchone())

    async def test_all_writes_failed_reseal_after_reconnect(self):
        self.endpoint.links = {"a"}
        await self.receive()
        await self.drain()
        (cmd,) = await self.event("tick")
        old = self.unpack(cmd)
        await self.event("disconnected")
        self.service.db.close()
        self.now = 900
        self.start()
        self.endpoint.links = {"replacement"}
        (fresh,) = await self.event("tick")
        data = self.unpack(fresh)
        self.assertNotEqual(old.message, data.message)
        self.assertNotEqual(old.attempt, data.attempt)
        self.assertEqual((data.created, data.expires), (900, 1500))
        self.assertEqual(self.security.seal_reply.call_count, 2)
        self.ai.answer.assert_awaited_once()
        self.assertEqual(
            self.service.rows("SELECT count(*) FROM jobs").fetchone()[0], 1
        )
        self.now = 86500
        self.assertFalse(await self.event("tick"))
        self.assertIsNone(self.service.rows("SELECT 1 FROM jobs").fetchone())

    async def test_lost_callback_does_not_duplicate_a_possibly_written_reply(self):
        await self.receive()
        await self.drain()
        await self.event("tick")
        self.service.db.close()
        self.now = 800
        self.start()
        self.assertFalse(await self.event("tick"))
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "unconfirmed"
        )

    async def test_previous_schema_never_reissues_uncertain_reply(self):
        await self.receive()
        await self.drain()
        await self.event("tick")
        with self.service.db:
            self.service.rows("ALTER TABLE outbox DROP COLUMN unresolved")
        self.service.db.close()
        self.now = 701
        self.start()
        self.assertFalse(await self.event("tick"))
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "unconfirmed"
        )

    async def test_failed_receipt_is_not_renewed(self):
        self.endpoint.links = {"a"}
        (cmd,) = await self.receive(replace(QUESTION, expires=105))
        self.assertFalse(await self.event("failed", attempt=cmd["attempt"]))
        self.now = 115
        self.assertFalse(await self.event("tick"))
        self.assertIsNone(self.service.rows("SELECT 1 FROM outbox").fetchone())

    async def test_helper_crash_does_not_confirm_write_failure(self):
        await self.receive()
        await self.drain()
        await self.event("tick")
        await self.event("stopped")
        self.now = 800
        self.endpoint.links = {"replacement"}
        self.assertFalse(await self.event("tick"))
        self.assertEqual(
            self.service.rows("SELECT state FROM jobs").fetchone()[0], "unconfirmed"
        )
