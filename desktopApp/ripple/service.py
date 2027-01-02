import asyncio
import hmac
import logging
import os
import time
from dataclasses import dataclass

from .assistant import online
from .config import limits
from .storage import Storage
from .wire import ACK, CONTROL, DATA, control, proof

DAY = 86400
BUSY = "Busy, try again later"


def reply_text(question, answer):
    return f"Re: {question[:40]}\n{answer}".encode()[:3500].decode(errors="ignore")


@dataclass(frozen=True)
class PendingReply:
    destination: bytes
    message_id: bytes
    body: bytes
    expires_at: float


class Service:
    def __init__(self, config, db, assistant, codec=None, send=None):
        self.config, self.db, self.assistant = config, db, assistant
        self.codec, self.send = codec, send
        self.links = {}
        self.active = set()
        self.deadlines = {}
        self.close_link = None
        self.queue = asyncio.Queue()
        self.status = asyncio.Queue()
        self.inflight = {}
        limits(config)
        self.store = Storage(db)
        self.replays = {}
        self.capacity = config.get("outbox_limit", 2048)
        self.rate = config.get("per_minute", 12)
        db.execute("""CREATE TABLE IF NOT EXISTS retries(peer BLOB, mid BLOB, attempts INTEGER,
                   due REAL, PRIMARY KEY(peer,mid))""")
        self.expire()
        if codec is not None:
            with db:
                db.execute(
                    """INSERT OR IGNORE INTO retries SELECT peer,mid,0,?
                    FROM outbox WHERE kind=6""",
                    (time.time() + 15,),
                )
        for peer, mid, question in db.execute("SELECT peer,mid,question FROM jobs ORDER BY rowid"):
            self.enqueue(peer, mid, self.store.open(b"job" + peer + mid, question).decode())

    async def run(self):
        """Keep the durable workers alive until the owning task is cancelled."""
        async with asyncio.TaskGroup() as group:
            group.create_task(self.maintenance())
            group.create_task(self.status_worker())
            await self.assistant.warm()
            for _ in range(self.config["workers"]):
                group.create_task(self.worker())

    def pending_replies(self):
        """Local handoff to the trusted app wiring. Never put these bytes directly on a link."""
        rows = self.db.execute(
            """SELECT peer,mid,data,at FROM outbox
            WHERE kind=? AND at>? ORDER BY rowid""",
            (DATA, time.time() - DAY),
        )
        for peer, mid, data, created in rows:
            yield PendingReply(
                peer, mid, self.store.open(b"reply" + peer + mid, data), created + DAY
            )

    def enqueue(self, peer, mid, question):
        queue = self.status if question == "/status" else self.queue
        queue.put_nowait((peer, mid))

    def expire(self):
        with self.db:
            for table in ("seen", "history", "outbox", "jobs"):
                self.db.execute(f"DELETE FROM {table} WHERE at<=?", (time.time() - DAY,))

            self.db.execute("DELETE FROM outbox WHERE kind=? AND deadline<=?", (ACK, time.time()))
            self.db.execute("""DELETE FROM retries WHERE NOT EXISTS
                (SELECT 1 FROM outbox WHERE peer=retries.peer AND kind=6 AND mid=retries.mid)""")

    def connected(self, endpoint):
        self.disconnected(endpoint)
        if len(self.links) >= 16 or len(self.deadlines) >= 4:
            self.close(endpoint)
            return
        hello = control(1, self.codec.local + b"\x04" + os.urandom(16))
        self.links[endpoint] = (hello, None)
        self.deadlines[endpoint] = time.monotonic() + 30
        self.send(endpoint, hello)

    def disconnected(self, endpoint):
        self.links.pop(endpoint, None)
        self.deadlines.pop(endpoint, None)
        self.active.discard(endpoint)
        self.replays.pop(endpoint, None)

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
                    self.replays[endpoint] = self.db.execute(
                        "SELECT peer,kind,mid FROM outbox ORDER BY rowid"
                    ).fetchall()
                    self.replay(endpoint)
                else:
                    self.close(endpoint)
            return
        if kind == 3 and length == 6:
            self.send(endpoint, control(4, packet[6:]))
            return
        if kind == 5 and length == 2:
            self.close(endpoint)
            return
        # Never advance the replay window unless admission commits too.
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            decoded = self.codec.decode_in_transaction(packet)
            if not decoded:
                return
            result = self.admit(*decoded)
            if result is None:
                self.db.rollback()
                return
        self.dispatch(result)

    def replay(self, endpoint):
        pending = self.replays.get(endpoint, [])
        for peer, kind, mid in pending[:8]:
            if endpoint not in self.active:
                break
            row = self.db.execute(
                """SELECT data,deadline FROM outbox
                WHERE peer=? AND kind=? AND mid=? AND at>?""",
                (peer, kind, mid, time.time() - DAY),
            ).fetchone()
            if row:
                self.broadcast(peer, kind, mid, *row, endpoints=[endpoint])
        del pending[:8]
        if not pending:
            self.replays.pop(endpoint, None)

    def broadcast(self, peer, kind, mid, data, deadline=None, *, endpoints=None):
        if self.codec is None or not self.active or peer not in self.codec.keys:
            return
        if kind == DATA:
            data = self.store.open(b"reply" + peer + mid, data)
        now = int(time.time())
        if kind == ACK and (deadline is None or deadline <= now):
            return
        packet = self.codec.encode(peer, kind, mid, data, now, deadline=deadline)
        for endpoint in endpoints or list(self.active):
            self.send(endpoint, packet)

    def save_reply(self, peer, question, answer):
        mid = os.urandom(16)
        sealed = self.store.seal(b"reply" + peer + mid, reply_text(question, answer).encode())
        row = peer, DATA, mid, sealed
        self.db.execute(
            "INSERT INTO outbox(peer,kind,mid,data,at) VALUES (?,?,?,?,?)", (*row, time.time())
        )
        if self.codec is not None:
            self.db.execute("INSERT INTO retries VALUES (?,?,0,?)", (peer, mid, time.time() + 15))
        return row

    def retry_due(self):
        if not self.active or self.replays:
            return
        now = time.time()
        rows = self.db.execute(
            """SELECT r.peer, r.mid, o.data, r.attempts
            FROM retries r JOIN outbox o ON o.peer=r.peer AND o.mid=r.mid AND o.kind=6
            WHERE r.due<=? AND r.attempts<3 AND o.at>? ORDER BY r.due LIMIT 8""",
            (now, now - DAY),
        ).fetchall()
        for peer, mid, data, attempts in rows:
            self.broadcast(peer, DATA, mid, data)
            with self.db:
                self.db.execute(
                    """UPDATE retries SET attempts=attempts+1,due=?
                    WHERE peer=? AND mid=?""",
                    (now + (30 if attempts == 0 else 60), peer, mid),
                )

    def accept(self, peer, kind, mid, data):
        """Already authenticated application delivery. Network ingress uses receive."""
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            result = self.admit(peer, kind, mid, data)
        if result is not None:
            self.dispatch(result)
        return result is not None

    def admit(self, peer, kind, mid, data, deadline=None):
        if len(peer) != 16 or len(mid) != 16 or (kind == ACK and data):
            return None
        now = time.time()
        if kind == ACK:
            self.db.execute(
                "DELETE FROM outbox WHERE peer=? AND kind=? AND mid=?", (peer, DATA, mid)
            )
            self.db.execute("DELETE FROM retries WHERE peer=? AND mid=?", (peer, mid))
            return ()
        if kind != DATA or len(data) > 3500:
            return None
        try:
            question = data.decode().strip()
        except UnicodeError:
            return None
        if not question:
            return None
        if deadline is None:
            deadline = int(now) + 600
        if deadline <= now:
            return None
        ack = peer, ACK, mid, b"", deadline
        if self.db.execute(
            "SELECT 1 FROM seen WHERE peer=? AND mid=? AND at>?", (peer, mid, now - DAY)
        ).fetchone():
            if self.codec is not None:
                # A new transmission can refresh an existing receipt without a second job.
                self.db.execute(
                    "UPDATE outbox SET deadline=max(deadline,?) WHERE peer=? AND kind=? AND mid=?",
                    (deadline, peer, ACK, mid),
                )
            return ack, None, None
        recent = self.db.execute(
            "SELECT count(*) FROM seen WHERE peer=? AND at>?", (peer, now - 60)
        ).fetchone()[0]
        # Reserve one future reply slot for every accepted job, even while offline.
        occupied = self.db.execute(
            "SELECT (SELECT count(*) FROM outbox)+(SELECT count(*) FROM jobs)"
        ).fetchone()[0]
        required = 2 if self.codec is not None else 1
        if recent >= self.rate or occupied + required > self.capacity:
            # No durable admission or ACK. The upstream sender can retry later.
            return None
        self.db.execute("INSERT OR REPLACE INTO seen VALUES (?,?,?)", (peer, mid, now))
        # With app-managed delivery, Mesh owns the receipt after accept() returns True.
        if self.codec is not None:
            self.db.execute(
                "INSERT OR REPLACE INTO outbox(peer,kind,mid,data,deadline,at) VALUES (?,?,?,?,?,?)",
                (*ack, now),
            )
        count = self.db.execute("SELECT count(*) FROM jobs WHERE peer=?", (peer,)).fetchone()[0]
        if question == "/reset":
            self.db.execute("DELETE FROM history WHERE peer=?", (peer,))
            self.db.execute("UPDATE jobs SET remember=0 WHERE peer=?", (peer,))
            return ack, self.save_reply(peer, question, "Context cleared."), None
        if (
            self.waiting() + self.status.qsize() >= self.config["waiting"]
            or count >= self.config["per_sender"]
        ):
            return ack, self.save_reply(peer, question, BUSY), None
        self.db.execute(
            "INSERT INTO jobs(peer,mid,question,at) VALUES (?,?,?,?)",
            (peer, mid, self.store.seal(b"job" + peer + mid, question.encode()), now),
        )
        return ack, None, (peer, mid, question)

    def dispatch(self, result):
        if result:
            ack, reply, job = result
            try:
                self.broadcast(*ack)
                if reply:
                    self.broadcast(*reply)
            finally:
                if job:
                    self.enqueue(*job)

    def history(self, peer):
        return self.store.history(peer, time.time() - DAY)

    async def status_worker(self):
        # A slow GPU or model warm-up should never delay the status command.
        while True:
            item = await self.status.get()
            try:
                await self.process(*item)
            finally:
                self.status.task_done()

    def waiting(self):
        return self.queue.qsize() + sum(len(held) for held in self.inflight.values())

    async def worker(self):
        while True:
            peer, mid = await self.queue.get()
            if peer in self.inflight:
                # Keep same-sender follow-ups ordered without tying up a model worker.
                self.inflight[peer].append(mid)
                continue
            self.inflight[peer] = []
            try:
                await self.process(peer, mid)
            finally:
                for held in self.inflight.pop(peer):
                    self.queue.put_nowait((peer, held))
                    self.queue.task_done()
                self.queue.task_done()

    async def process(self, peer, mid):
        self.expire()
        row = self.db.execute(
            "SELECT question FROM jobs WHERE peer=? AND mid=?", (peer, mid)
        ).fetchone()
        if not row:
            return
        started = time.monotonic()
        question = self.store.open(b"job" + peer + mid, row[0]).decode()
        if question == "/status":
            state = "online" if await asyncio.to_thread(online) else "offline"
            answer = f"Queue length {self.waiting()}, internet {state}."
        else:
            answer = await self.assistant.answer(question, self.history(peer))
        with self.db:
            job = self.db.execute(
                "DELETE FROM jobs WHERE peer=? AND mid=? RETURNING remember,at", (peer, mid)
            ).fetchone()
            if not job or job[1] <= time.time() - DAY:
                return
            if job[0] and question != "/status":
                self.store.remember(peer, question, answer, time.time())
            reply = self.save_reply(peer, question, answer)
        logging.getLogger(__name__).info(
            "completed id=%s elapsed=%.3f", mid.hex(), time.monotonic() - started
        )
        self.broadcast(*reply)

    async def maintenance(self):
        while True:
            await asyncio.sleep(1)
            for endpoint, deadline in list(self.deadlines.items()):
                if time.monotonic() >= deadline:
                    self.close(endpoint)
            self.expire()
            for endpoint in list(self.replays):
                self.replay(endpoint)
            self.retry_due()
