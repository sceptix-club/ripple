import asyncio
import json
import os
import sqlite3
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from ripple.assistant import Assistant, Search, messages
from ripple.service import Service, reply_text
from ripple.transport import Fragments, chunks
from ripple.wire import ACK, DATA, TrialCodec, control, proof

PC, PHONE, OTHER, MID = [bytes([i]) * 16 for i in range(1, 5)]
KEY = bytes(range(32))
CONFIG = {
    "waiting": 20,
    "per_sender": 2,
    "workers": 1,
    "search": {},
    "ollama": "http://localhost",
    "model": "trial",
}


class Desktop(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.mobile = sqlite3.connect(":memory:")
        self.addCleanup(self.mobile.close)
        self.pc = TrialCodec(PC, {PHONE: KEY, OTHER: KEY[::-1]}, self.db)
        self.phone = TrialCodec(PHONE, {PC: KEY}, self.mobile)
        self.ai = Assistant(CONFIG)
        self.ai.chat = AsyncMock(return_value={"message": {"content": "answer"}})
        self.sent = []
        self.service = self.start()

    def start(self):
        return Service(CONFIG, self.db, self.ai, self.pc, lambda e, p: self.sent.append((e, p)))

    def connect(self, endpoint):
        s = self.service
        s.connected(endpoint)
        local = self.sent.pop()[1]
        remote = control(1, PHONE + bytes(17))
        s.receive(endpoint, remote)
        self.assertEqual(self.sent.pop()[1], control(2, proof(KEY, local, remote)))
        s.receive(endpoint, control(2, proof(KEY, remote, local)))

    async def drain(self):
        tasks = [
            asyncio.create_task(self.service.worker()),
            asyncio.create_task(self.service.status_worker()),
        ]
        try:
            await asyncio.wait_for(self.service.queue.join(), 2)
            await asyncio.wait_for(self.service.status.join(), 2)
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_mesh(self):
        self.connect("a")
        self.connect("b")
        s = self.service
        frame = self.phone.encode(PC, DATA, MID, b"hello")
        for endpoint in ("a", "b"):
            s.receive(endpoint, frame)
        self.assertEqual([e for e, _ in sorted(self.sent)], ["a", "b"])
        self.assertEqual(self.phone.decode(self.sent[0][1]), (PC, ACK, MID, b""))
        s.receive("b", self.phone.encode(PC, DATA, MID, b"hello"))
        self.assertEqual(s.queue.qsize(), 1)
        await self.drain()
        self.ai.chat.assert_awaited_once()
        _, kind, rid, text = self.phone.decode(self.sent[-1][1])
        self.assertEqual((kind, text), (DATA, b"Re: hello\nanswer"))
        self.assertNotEqual(rid, MID)
        s.accept(OTHER, ACK, rid, b"")
        self.assertEqual(self.db.execute("SELECT count(*) FROM outbox").fetchone()[0], 2)
        s.receive("a", self.phone.encode(PC, ACK, rid, b""))
        self.assertEqual(self.db.execute("SELECT kind FROM outbox").fetchall(), [(ACK,)])

    async def test_restart_and_offline_delivery(self):
        self.connect("a")
        self.service.receive("a", self.phone.encode(PC, DATA, MID, b"hello"))
        self.service = self.start()
        self.connect("b")

        async def leave(_):
            self.service.disconnected("b")
            return {"message": {"content": "done"}}

        self.ai.chat.side_effect = leave
        await self.drain()
        self.sent.clear()
        self.connect("c")
        self.assertEqual(len(self.sent), 2)
        self.assertEqual(self.phone.decode(self.sent[-1][1])[3], b"Re: hello\ndone")
        self.db.execute("UPDATE outbox SET at=0")
        self.service.expire()
        self.assertFalse(self.db.execute("SELECT * FROM outbox").fetchall())

    async def test_limits(self):
        for i in range(3):
            self.service.accept(PHONE, DATA, bytes([i]) * 16, b"hi")
        self.assertEqual(self.service.queue.qsize(), 2)
        for i in range(19):
            self.service.accept(os.urandom(16), DATA, MID, b"hi")
        self.assertEqual(self.service.queue.qsize(), 20)
        self.assertEqual(
            [
                self.service.store.open(b"reply" + peer + mid, data)
                for peer, mid, data in self.db.execute(
                    "SELECT peer,mid,data FROM outbox WHERE kind=6"
                )
            ],
            [b"Re: hi\nBusy, try again later"] * 2,
        )

    async def test_context(self):
        s = self.service
        for i in range(8):
            s.accept(PHONE, DATA, os.urandom(16), str(i).encode())
            await self.drain()
        self.assertEqual(s.history(PHONE)[0], ("2", "answer"))
        self.assertEqual(s.history(OTHER), [])
        self.assertEqual(len(messages([("x" * 4000, "a"), ("b", "c")], "d", [])), 4)
        s.accept(PHONE, DATA, os.urandom(16), b"/reset")
        self.assertFalse(s.history(PHONE))
        with patch("ripple.service.online", return_value=False):
            s.accept(PHONE, DATA, MID, b"/status")
            await self.drain()
        self.assertEqual(self.ai.chat.await_count, 8)
        mid, data = self.db.execute("SELECT mid,data FROM outbox ORDER BY rowid DESC").fetchone()
        self.assertIn(b"offline", s.store.open(b"reply" + PHONE + mid, data))

    async def test_search(self):
        search = Search({"ddgs": True, "searxng": "local"})
        self.ai.search = search
        with (
            patch.object(search, "ddgs", side_effect=TimeoutError),
            patch.object(
                search,
                "searxng",
                return_value=[
                    {
                        "title": "title",
                        "content": "snippet",
                        "url": "https://example.com",
                        "hidden": "secret",
                    }
                ]
                * 9,
            ) as fallback,
        ):
            self.assertEqual(await self.ai.answer("/web ask", []), "answer")
            results = await search.find("ask")
            self.assertEqual(len(results), 5)
            self.assertEqual(set(results[0]), {"title", "url", "snippet"})
            fallback.assert_called_once()
        with patch.object(search, "find", AsyncMock(return_value=[])):
            self.assertEqual(await self.ai.answer("/web other", []), "(no web access) answer")
        self.ai.chat.side_effect = TimeoutError
        self.assertIn("unavailable", await self.ai.answer("test", []))

    def test_frame(self):
        frame = self.phone.encode(PC, DATA, MID, b"question", 100)
        self.assertNotIn(b"question", frame)
        for i in (0, 4, 5, 6, 22, 38, 75, 78, 79, -1):
            p = bytearray(frame)
            p[i] ^= 128
            self.assertIsNone(self.pc.decode(bytes(p), 100))
        for p in (frame[:-1], frame + b"x", b""):
            self.assertIsNone(self.pc.decode(p, 100))
        self.assertIsNone(self.pc.decode(frame, 700))
        self.assertEqual(self.pc.decode(frame, 100)[3], b"question")
        self.assertIsNone(self.pc.decode(frame, 100))

    def test_fragments_and_cut(self):
        answer = reply_text("x" * 70, "🌊" * 2000)
        self.assertLessEqual(len(answer.encode()), 3500)
        self.assertNotIn("�", answer)
        self.assertEqual(answer.splitlines()[0], "Re: " + "x" * 40)
        fragments = Fragments()
        for part in reversed(list(chunks(answer.encode()))):
            packet = fragments.add(part)
        self.assertEqual(packet, answer.encode())

    def test_vectors(self):
        for vector in json.loads(Path(__file__).with_name("vectors.json").read_text()):
            data = self.pc.decode(bytes.fromhex(vector["frame"]), 100)
            self.assertEqual(data, (PHONE, vector["kind"], MID, vector["text"].encode()))

    async def test_reset_during_generation(self):
        s = self.service
        s.accept(PHONE, DATA, MID, b"original")

        async def reset(_):
            s.accept(PHONE, DATA, os.urandom(16), b"/reset")
            return {"message": {"content": "prior response"}}

        self.ai.chat.side_effect = reset
        await self.drain()
        self.assertEqual(s.history(PHONE), [])

    async def test_multiple_workers(self):
        s = self.service
        seen = []
        ready = asyncio.Event()

        async def answer(question, history):
            seen.append(question)
            if len(seen) == 2:
                ready.set()
            await ready.wait()
            return "answer"

        self.ai.answer = answer
        for peer, message in [(PHONE, b"first"), (OTHER, b"other"), (PHONE, b"second")]:
            s.accept(peer, DATA, os.urandom(16), message)
        task = asyncio.create_task(s.worker())
        try:
            await self.drain()
            self.assertEqual(seen, ["first", "other", "second"])
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    def test_no_traffic_before_auth(self):
        s = self.service
        s.connected("a")
        s.receive("a", self.phone.encode(PC, DATA, MID, b"ignored"))
        s.receive("a", control(1, PHONE + bytes(17)))
        s.receive("a", control(2, bytes(32)))
        self.assertEqual(s.active, set())
        self.assertTrue(s.queue.empty())

    def test_expiry(self):
        s = self.service
        s.accept(PHONE, DATA, MID, b"hello")
        self.db.execute("UPDATE jobs SET at=0")
        self.db.execute("UPDATE seen SET at=0")
        self.db.execute("INSERT INTO history VALUES (?,?,?,0)", (PHONE, "old", "old"))
        s = self.start()
        self.assertTrue(s.queue.empty())
        self.assertEqual(s.history(PHONE), [])
        s.accept(PHONE, DATA, MID, b"new")
        self.assertEqual(s.queue.qsize(), 1)

    async def test_follow_up_does_not_block_other_senders(self):
        s = self.service
        started = []
        other_started = asyncio.Event()
        release = asyncio.Event()

        async def answer(question, history):
            started.append(question)
            if question == "first":
                await release.wait()
            elif question == "other":
                other_started.set()
            else:
                self.assertEqual(history, [("first", "answer")])
            return "answer"

        self.ai.answer = answer
        for peer, message in [(PHONE, b"first"), (PHONE, b"second"), (OTHER, b"other")]:
            s.accept(peer, DATA, os.urandom(16), message)
        tasks = [asyncio.create_task(s.worker()) for _ in range(2)]
        try:
            await asyncio.wait_for(other_started.wait(), 1)
            self.assertEqual(started, ["first", "other"])
            self.assertEqual(s.waiting(), 1)
            release.set()
            await asyncio.wait_for(s.queue.join(), 1)
            self.assertEqual(started, ["first", "other", "second"])
            self.assertEqual(s.inflight, {})
            self.assertEqual(s.history(PHONE), [("first", "answer"), ("second", "answer")])
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def test_concurrent_duplicate_bursts_and_rate_limit(self):

        generated = []

        async def answer(question, history):
            generated.append((question, [q for q, _ in history]))
            await asyncio.sleep(0)
            return "done"

        self.ai.answer = answer
        s = Service(CONFIG | {"workers": 4}, self.db, self.ai)
        workers = [asyncio.create_task(s.worker()) for _ in range(4)]
        expected = {}
        try:
            for batch in range(10):
                for sender in range(10):
                    peer = sender.to_bytes(16, "big")
                    for index in range(2 * batch, 2 * batch + 2):
                        mid = os.urandom(16)
                        question = f"{sender} {index}"
                        for _ in range(3):
                            accepted = s.accept(peer, DATA, mid, question.encode())
                            self.assertEqual(accepted, index < 12)
                        if index < 12:
                            expected[question] = [
                                f"{sender} {i}" for i in range(max(0, index - 6), index)
                            ]
                await asyncio.wait_for(s.queue.join(), 5)
                replies = list(s.pending_replies())
                self.assertEqual(len(replies), 20 if batch < 6 else 0)
                for reply in replies:
                    self.assertTrue(s.accept(reply.destination, ACK, reply.message_id, b""))
            self.assertEqual(len(generated), 120)
            self.assertEqual(dict(generated), expected)
            self.assertEqual(list(s.pending_replies()), [])
            self.assertEqual(self.db.execute("PRAGMA integrity_check").fetchone(), ("ok",))
        finally:
            for task in workers:
                task.cancel()
            await asyncio.gather(*workers, return_exceptions=True)
