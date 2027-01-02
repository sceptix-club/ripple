"""Single event-loop owner. SQLite is authoritative across process restarts."""

import asyncio
import logging
import secrets
import sqlite3
import time
from contextlib import contextmanager

from .ai import OFFLINE
from .config import DEFAULTS
from .storage import Storage, instance_lock
from .wire import ID_BYTES, MAX_PAYLOAD, ROUTED_HEADER, Kind

log = logging.getLogger(__name__)
BUSY = "Busy, try again later"


def format_reply(question, answer, config=DEFAULTS):
    prefix = OFFLINE if answer.startswith(OFFLINE) else ""
    text = f"{prefix}Re: {question[: config['subject_chars']]}\n{answer.removeprefix(OFFLINE)}"
    return text.encode()[: config["reply_bytes"]].decode(errors="ignore")


class Service:
    @classmethod
    @contextmanager
    def open(cls, path, config, ai):
        with instance_lock(path):
            service = cls(path, config, ai)
            try:
                yield service
            finally:
                service.db.close()

    def __init__(self, path, config, ai, clock=time.time):
        self.config = DEFAULTS | config
        self.clock = clock
        self.ai = ai
        self.db = sqlite3.connect(path)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA secure_delete=ON;
        CREATE TABLE IF NOT EXISTS jobs(
          id INTEGER PRIMARY KEY AUTOINCREMENT, sender BLOB, mid BLOB, question TEXT, received INTEGER,
          state TEXT, answer TEXT, reply BLOB UNIQUE, history INTEGER DEFAULT 0,
          UNIQUE(sender,mid));
        CREATE TABLE IF NOT EXISTS outbox(
          peer BLOB, mid BLOB, kind INTEGER, payload BLOB, created INTEGER, expires INTEGER,
          sends INTEGER DEFAULT 0, due INTEGER DEFAULT 0, unresolved INTEGER DEFAULT 0,
          PRIMARY KEY(peer,mid,kind));
        """)
        try:
            self.storage = Storage(self.db)
            with self.db:
                if "unresolved" not in {
                    row[1] for row in self.rows("PRAGMA table_info(outbox)")
                }:
                    # Older entries have no record of callbacks lost during shutdown.
                    self.rows(
                        "ALTER TABLE outbox ADD COLUMN unresolved INTEGER DEFAULT 1"
                    )
                self.rows("UPDATE jobs SET state='waiting' WHERE state='running'")
        except Exception:
            self.db.close()
            raise
        self.queue = asyncio.Queue()
        self.active = set()
        self.scheduled = set()
        self.cleanup()
        self.schedule()

    def rows(self, sql, *args):
        return self.db.execute(sql, args)

    def cleanup(self):
        now = int(self.clock())
        with self.db:
            self.rows(
                "DELETE FROM jobs WHERE received<=?", now - self.config["retention_s"]
            )
            # Retain the completed job only when every submitted write failed.
            # F13 requires a fresh message ID for a new envelope after expiry.
            self.rows(
                """UPDATE jobs SET state='ready', reply=randomblob(16)
                   WHERE state='sent' AND answer IS NOT NULL AND question IS NOT NULL
                   AND reply IN (SELECT mid FROM outbox WHERE kind=? AND expires<=?
                                 AND sends=0 AND unresolved=0)""",
                Kind.DATA,
                now,
            )
            self.rows(
                """UPDATE jobs SET state='unconfirmed',
                    question=CASE WHEN history=0 THEN NULL ELSE question END,
                    answer=CASE WHEN history=0 THEN NULL ELSE answer END
                    WHERE state='sent' AND reply IN
                    (SELECT mid FROM outbox WHERE kind=? AND expires<=?)""",
                Kind.DATA,
                now,
            )
            self.rows("DELETE FROM outbox WHERE expires<=?", now)

    def waiting(self):
        return self.rows("SELECT count(*) FROM jobs WHERE state='waiting'").fetchone()[
            0
        ]

    def accept(self, sender, mid, q, ack=None):
        q = q.strip()
        if not q or len(q.encode()) > MAX_PAYLOAD:
            raise ValueError("question size")
        self.cleanup()
        with self.db:
            self.rows("BEGIN IMMEDIATE")
            prior = self.rows(
                "SELECT id FROM jobs WHERE sender=? AND mid=?", sender, mid
            ).fetchone()
            if ack:
                # Reserve room for the durable receipt before committing a job.
                count, size = self.rows(
                    """SELECT count(*),coalesce(sum(length(payload)+?),0)
                    FROM outbox WHERE NOT (peer=? AND mid=? AND kind=?)""",
                    ROUTED_HEADER,
                    sender,
                    mid,
                    Kind.ACK,
                ).fetchone()
                if (
                    count >= self.config["outbox_entries"]
                    or size + ROUTED_HEADER + len(ack.payload)
                    > self.config["outbox_bytes"]
                ):
                    return None
                if (
                    not prior
                    and self.rows(
                        "SELECT count(*) FROM jobs WHERE state IN ('waiting','running','ready','sent')"
                    ).fetchone()[0]
                    >= self.config["outbox_entries"]
                ):
                    return None
            if prior:
                job = prior[0]
            else:
                count = self.rows(
                    "SELECT count(*) FROM jobs WHERE sender=? AND state IN ('waiting','running')",
                    sender,
                ).fetchone()[0]
                busy = (
                    self.waiting() >= self.config["waiting"]
                    or count >= self.config["per_sender"]
                )
                job = self.rows(
                    "INSERT INTO jobs(sender,mid,question,received,state) VALUES(?,?,?,?,'waiting')",
                    sender,
                    mid,
                    self.storage.write(b"q" + sender + mid, q),
                    int(self.clock()),
                ).lastrowid
                if q == "/status":
                    state = {None: "unknown", True: "available", False: "unavailable"}[
                        self.ai.online
                    ]
                    self.finish(
                        job,
                        f"Waiting: {self.waiting() - 1}. Internet (last search): {state}.",
                        False,
                    )
                elif busy:
                    self.finish(job, BUSY, False)
            if ack:
                self.rows(
                    """INSERT INTO outbox(peer,mid,kind,payload,created,expires)
                       VALUES(?,?,?,?,?,?) ON CONFLICT(peer,mid,kind) DO UPDATE SET
                       payload=excluded.payload,created=excluded.created,expires=excluded.expires""",
                    sender,
                    mid,
                    Kind.ACK,
                    ack.payload,
                    ack.created,
                    ack.expires,
                )
        self.schedule()
        return job

    def finish(self, job, answer, history):
        sender, mid = self.rows(
            "SELECT sender,mid FROM jobs WHERE id=?", job
        ).fetchone()
        self.rows(
            "UPDATE jobs SET state='ready',answer=?,reply=?,history=? WHERE id=?",
            self.storage.write(b"a" + sender + mid, answer),
            secrets.token_bytes(ID_BYTES),
            history,
            job,
        )

    def schedule(self):
        for row in self.rows(
            "SELECT sender,min(id) FROM jobs WHERE state='waiting' GROUP BY sender ORDER BY min(id)"
        ):
            sender, job = row
            if sender not in self.active and job not in self.scheduled:
                self.queue.put_nowait((sender, job))
                self.scheduled.add(job)

    async def worker(self):
        while True:
            sender, job = await self.queue.get()
            self.scheduled.discard(job)
            self.active.add(sender)
            started = time.monotonic()
            try:
                self.cleanup()
                row = self.rows(
                    "SELECT question,mid FROM jobs WHERE id=? AND state='waiting'", job
                ).fetchone()
                if row is None:
                    continue
                question = self.storage.read(b"q" + sender + row[1], row[0])
                with self.db:
                    self.rows("UPDATE jobs SET state='running' WHERE id=?", job)
                if question == "/reset":
                    with self.db:
                        self.rows(
                            "UPDATE jobs SET history=0,question=NULL,answer=NULL WHERE sender=? AND history=1 AND state IN ('done','sent','unconfirmed')",
                            sender,
                        )
                        self.rows(
                            "UPDATE jobs SET history=0 WHERE sender=? AND history=1",
                            sender,
                        )
                        self.finish(job, "Context cleared.", False)
                else:
                    history = [
                        (
                            self.storage.read(b"q" + sender + r[2], r[0]),
                            self.storage.read(b"a" + sender + r[2], r[1]),
                        )
                        for r in self.rows(
                            "SELECT question,answer,mid FROM jobs WHERE sender=? AND history=1 ORDER BY id DESC LIMIT ?",
                            sender,
                            self.config["history_exchanges"],
                        )
                    ][::-1]
                    answer = await self.ai.answer(question, history)
                    with self.db:
                        if self.rows("SELECT 1 FROM jobs WHERE id=?", job).fetchone():
                            self.finish(job, answer, True)
                log.info(
                    "job=%d elapsed_ms=%d", job, 1000 * (time.monotonic() - started)
                )
            finally:
                self.active.remove(sender)
                self.schedule()
                self.queue.task_done()

    async def ask(self, sender, q):
        mid = secrets.token_bytes(ID_BYTES)
        job = self.accept(sender, mid, q)
        while True:
            row = self.rows("SELECT answer FROM jobs WHERE id=?", job).fetchone()
            if row[0] is not None:
                with self.db:
                    self.rows("UPDATE jobs SET state='done' WHERE id=?", job)
                return format_reply(
                    q, self.storage.read(b"a" + sender + mid, row[0]), self.config
                )
            await asyncio.sleep(0.02)
