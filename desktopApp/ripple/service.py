import asyncio
import hmac
import logging
import os
import time
from collections import defaultdict

from .assistant import online
from .wire import ACK, CONTROL, DATA, control, proof

DAY = 86400
BUSY = "Busy, try again later"


def reply_text(question, answer):
    return f"Re: {question[:40]}\n{answer}".encode()[:3500].decode(errors="ignore")


class Service:
    def __init__(self, config, db, assistant, codec, send):
        self.config, self.db, self.assistant = config, db, assistant
        self.codec, self.send = codec, send
        self.links = {}
        self.active = set()
        self.deadlines = {}
        self.close_link = None
        self.queue = asyncio.Queue()
        self.status = asyncio.Queue()
        self.locks = defaultdict(asyncio.Lock)
        if not 1 <= config["workers"] <= 20:
            raise ValueError("Invalid worker count")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS seen(peer BLOB, mid BLOB, at INTEGER, PRIMARY KEY(peer,mid));
            CREATE TABLE IF NOT EXISTS jobs(peer BLOB, mid BLOB, question TEXT, at INTEGER,
                remember INTEGER DEFAULT 1, PRIMARY KEY(peer,mid));
            CREATE TABLE IF NOT EXISTS history(peer BLOB, question TEXT, answer TEXT, at INTEGER);
            CREATE TABLE IF NOT EXISTS outbox(peer BLOB, kind INTEGER, mid BLOB, data BLOB,
                at INTEGER, PRIMARY KEY(peer,kind,mid));
        """)
        self.expire()
        for peer, mid, question in db.execute("SELECT peer,mid,question FROM jobs ORDER BY rowid"):
            self.enqueue(peer, mid, question)

    def enqueue(self, peer, mid, question):
        queue = self.status if question == "/status" else self.queue
        queue.put_nowait((peer, mid))

    def expire(self):
        with self.db:
            for table in ("seen", "history", "outbox", "jobs"):
                self.db.execute(f"DELETE FROM {table} WHERE at<=?", (time.time() - DAY,))

    def connected(self, endpoint):
        self.disconnected(endpoint)
        hello = control(1, self.codec.local + b"\x04" + os.urandom(16))
        self.links[endpoint] = (hello, None)
        self.deadlines[endpoint] = time.monotonic() + 30
        self.send(endpoint, hello)

    def disconnected(self, endpoint):
        self.links.pop(endpoint, None)
        self.deadlines.pop(endpoint, None)
        self.active.discard(endpoint)

    def close(self, endpoint):
        self.disconnected(endpoint)
        if self.close_link:
            self.close_link(endpoint)

    def receive(self, endpoint, packet):
        if endpoint not in self.links or not 6 <= len(packet) <= 8196:
            return
        length, version, kind = CONTROL.unpack_from(packet)
        if length != len(packet) - 4 or version != 1:
            return
        if endpoint not in self.active:
            local, remote = self.links[endpoint]
            if kind == 1 and len(packet) == 39 and packet[6:22] in self.codec.keys:
                self.links[endpoint] = (local, packet)
                key = self.codec.keys[packet[6:22]]
                self.send(endpoint, control(2, proof(key, local, packet)))
            elif kind == 2 and remote:
                key = self.codec.keys[remote[6:22]]
                if hmac.compare_digest(packet[6:], proof(key, remote, local)):
                    self.deadlines.pop(endpoint, None)
                    self.active.add(endpoint)
                    self.expire()
                    rows = self.db.execute("SELECT peer,kind,mid,data FROM outbox ORDER BY rowid")
                    for row in rows:
                        self.broadcast(*row, endpoints=[endpoint])
                else:
                    self.close(endpoint)
            return
        if kind == 3 and length == 6:
            self.send(endpoint, control(4, packet[6:]))
            return
        if kind == 5 and length == 2:
            self.close(endpoint)
            return
        decoded = self.codec.decode(packet)
        if decoded:
            self.accept(*decoded)

    def broadcast(self, peer, kind, mid, data, endpoints=None):
        if not self.active or peer not in self.codec.keys:
            return
        packet = self.codec.encode(peer, kind, mid, data)
        for endpoint in endpoints or self.active:
            self.send(endpoint, packet)

    def save_reply(self, peer, question, answer):
        row = peer, DATA, os.urandom(16), reply_text(question, answer).encode()
        self.db.execute("INSERT INTO outbox VALUES (?,?,?,?,?)", (*row, time.time()))
        return row

    def accept(self, peer, kind, mid, data):
        self.expire()
        if kind == ACK:
            with self.db:
                self.db.execute(
                    "DELETE FROM outbox WHERE peer=? AND kind=? AND mid=?", (peer, DATA, mid)
                )
            return
        try:
            question = data.decode().strip()
        except UnicodeError:
            return
        if not question:
            return
        answer = None
        ack = peer, ACK, mid, b""
        with self.db:
            fresh = self.db.execute(
                "INSERT OR IGNORE INTO seen VALUES (?,?,?)", (peer, mid, time.time())
            ).rowcount
            if fresh:
                self.db.execute(
                    "INSERT OR REPLACE INTO outbox VALUES (?,?,?,?,?)", (*ack, time.time())
                )
                count = self.db.execute(
                    "SELECT count(*) FROM jobs WHERE peer=?", (peer,)
                ).fetchone()[0]
                if question == "/reset":
                    self.db.execute("DELETE FROM history WHERE peer=?", (peer,))
                    self.db.execute("UPDATE jobs SET remember=0 WHERE peer=?", (peer,))
                    answer = self.save_reply(peer, question, "Context cleared.")
                elif self.queue.qsize() + self.status.qsize() >= min(
                    self.config["waiting"], 20
                ) or count >= min(self.config["per_sender"], 2):
                    answer = self.save_reply(peer, question, BUSY)
                else:
                    self.db.execute(
                        "INSERT INTO jobs(peer,mid,question,at) VALUES (?,?,?,?)",
                        (peer, mid, question, time.time()),
                    )
        self.broadcast(*ack)
        if answer:
            self.broadcast(*answer)
        elif fresh:
            self.enqueue(peer, mid, question)

    def history(self, peer):
        rows = self.db.execute(
            """SELECT question,answer FROM history WHERE peer=? AND at>?
            ORDER BY rowid DESC LIMIT 6""",
            (peer, time.time() - DAY),
        )
        return list(rows)[::-1]

    async def status_worker(self):
        # A slow GPU or model warm-up should never delay the status command.
        while True:
            item = await self.status.get()
            try:
                await self.process(*item)
            finally:
                self.status.task_done()

    async def worker(self):
        while True:
            peer, mid = await self.queue.get()
            try:
                async with self.locks[peer]:
                    await self.process(peer, mid)
            finally:
                self.queue.task_done()

    async def process(self, peer, mid):
        self.expire()
        row = self.db.execute(
            "SELECT question FROM jobs WHERE peer=? AND mid=?", (peer, mid)
        ).fetchone()
        if not row:
            return
        started = time.monotonic()
        question = row[0]
        if question == "/status":
            state = "online" if await asyncio.to_thread(online) else "offline"
            answer = f"Queue length {self.queue.qsize()}, internet {state}."
        else:
            answer = await self.assistant.answer(question, self.history(peer))
        with self.db:
            job = self.db.execute(
                "DELETE FROM jobs WHERE peer=? AND mid=? RETURNING remember,at", (peer, mid)
            ).fetchone()
            if not job or job[1] <= time.time() - DAY:
                return
            if job[0] and question != "/status":
                self.db.execute(
                    "INSERT INTO history VALUES (?,?,?,?)", (peer, question, answer, time.time())
                )
            reply = self.save_reply(peer, question, answer)
        logging.getLogger(__name__).info(
            "completed id=%s elapsed=%.3f", mid.hex(), time.monotonic() - started
        )
        self.broadcast(*reply)

    async def maintenance(self):
        while True:
            await asyncio.sleep(5)
            for endpoint, deadline in list(self.deadlines.items()):
                if time.monotonic() >= deadline:
                    self.close(endpoint)
            self.expire()
