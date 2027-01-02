"""Endpoint only. The caller must supply verified links and Security's envelope adapter."""

import secrets
from typing import Protocol

from .jobs import format_reply
from .wire import (
    ID_BYTES,
    MAX_LIFETIME,
    MAX_PAYLOAD,
    ROUTED_HEADER,
    Frame,
    Kind,
    decode,
)

# F10 requires a first send followed by three retry rounds.
RETRY_DELAYS = (15, 30, 60)


class Identity(Protocol):
    def verified_question(self, frame: Frame) -> str: ...
    def receipt(self, request: Frame, created: int) -> bytes: ...
    def seal_reply(
        self, peer: bytes, mid: bytes, created: int, expires: int, text: str
    ) -> bytes: ...
    def verified_receipt(self, frame: Frame) -> bool: ...


class Delivery:
    def __init__(self, service, node, identity: Identity):
        self.service = service
        self.node = node
        self.identity = identity
        self.pending = {}

    def receive(self, raw):
        s = self.service
        now = int(s.clock())
        f = decode(raw, now)
        if f.destination != self.node or f.source == self.node:
            return
        if f.kind == Kind.DATA:
            q = self.identity.verified_question(f)
            ack = Frame(
                Kind.ACK,
                self.identity.receipt(f, now),
                self.node,
                f.source,
                f.message,
                secrets.token_bytes(ID_BYTES),
                now,
                f.expires,
            )
            ack.encode(now)
            job = s.accept(f.source, f.message, q, ack)
            if job is not None:
                # A late callback for an older receipt must not drop its replacement.
                self.cancel(f.source, f.message, Kind.ACK)
            return job
        if f.kind == Kind.ACK:
            key = (f.source, f.message)
            row = s.rows(
                "SELECT created,expires FROM outbox WHERE peer=? AND mid=? AND kind=?",
                *key,
                Kind.DATA,
            ).fetchone()
            if (
                row
                and row[0] <= f.created
                and now < row[1]
                and f.expires <= row[1]
                and self.identity.verified_receipt(f)
            ):
                with s.db:
                    s.rows(
                        "DELETE FROM outbox WHERE peer=? AND mid=? AND kind=?",
                        *key,
                        Kind.DATA,
                    )
                    s.rows(
                        """UPDATE jobs SET state='done',
                             question=CASE WHEN history=0 THEN NULL ELSE question END,
                             answer=CASE WHEN history=0 THEN NULL ELSE answer END
                             WHERE sender=? AND reply=?""",
                        *key,
                    )

                self.cancel(*key, Kind.DATA)

    def cancel(self, peer, mid, kind):
        for attempt, item in list(self.pending.items()):
            if item[:3] == (peer, mid, kind):
                del self.pending[attempt]

    def dispatch(self, links):
        """Yield (attempt, endpoint, bytes). Call written only on transport success."""
        s = self.service
        now = int(s.clock())
        s.cleanup()
        self.pending = {k: v for k, v in self.pending.items() if v[-1] > now}
        if not links:
            return
        with s.db:
            count, size = s.rows(
                "SELECT count(*),coalesce(sum(length(payload)+?),0) FROM outbox",
                ROUTED_HEADER,
            ).fetchone()
            for job in s.rows("SELECT * FROM jobs WHERE state='ready' ORDER BY id"):
                if count >= s.config["outbox_entries"]:
                    break
                peer, mid = job["sender"], job["reply"]
                expires = min(
                    now + MAX_LIFETIME, job["received"] + s.config["retention_s"]
                )
                text = format_reply(
                    s.storage.read(b"q" + peer + job["mid"], job["question"]),
                    s.storage.read(b"a" + peer + job["mid"], job["answer"]),
                    s.config,
                )
                payload = self.identity.seal_reply(peer, mid, now, expires, text)
                if not 1 <= len(payload) <= MAX_PAYLOAD:
                    raise ValueError("sealed size")
                size += len(payload) + ROUTED_HEADER
                if size > s.config["outbox_bytes"]:
                    break
                s.rows(
                    "INSERT INTO outbox(peer,mid,kind,payload,created,expires,unresolved) VALUES(?,?,?,?,?,?,0)",
                    peer,
                    mid,
                    Kind.DATA,
                    payload,
                    now,
                    expires,
                )
                s.rows("UPDATE jobs SET state='sent' WHERE id=?", job["id"])
                count += 1
        busy = {v[:3] for v in self.pending.values()}
        for row in list(
            s.rows(
                "SELECT * FROM outbox WHERE due<=? AND sends<? ORDER BY kind DESC,created",
                now,
                1 + len(RETRY_DELAYS),
            )
        ):
            key = row["peer"], row["mid"], row["kind"]
            if key in busy:
                continue
            attempt = secrets.token_bytes(ID_BYTES)
            raw = Frame(
                Kind(row["kind"]),
                row["payload"],
                self.node,
                row["peer"],
                row["mid"],
                attempt,
                row["created"],
                row["expires"],
            ).encode(now)
            if row["kind"] == Kind.DATA:
                # A crash or timeout before the callback leaves delivery uncertain.
                with s.db:
                    s.rows(
                        "UPDATE outbox SET unresolved=unresolved+1 WHERE peer=? AND mid=? AND kind=?",
                        *key,
                    )
            self.pending[attempt] = (
                *key,
                min(now + s.config["write_timeout_s"], row["expires"]),
            )
            for link in links:
                yield attempt, link, raw

    def failed(self, attempt):
        """No link wrote this round. Delay resubmission without consuming a send."""
        item = self.pending.pop(attempt, None)
        if item is None:
            return
        s = self.service
        now = int(s.clock())
        with s.db:
            s.rows(
                """UPDATE outbox SET due=max(due,?), unresolved=max(0,unresolved-1)
                   WHERE peer=? AND mid=? AND kind=? AND expires>?""",
                now + RETRY_DELAYS[0],
                *item[:3],
                now,
            )

    def written(self, attempt):
        item = self.pending.pop(attempt, None)
        s = self.service
        now = int(s.clock())
        if not item or now >= item[-1]:
            return
        key = item[:3]
        with s.db:
            if key[2] == Kind.ACK:
                s.rows("DELETE FROM outbox WHERE peer=? AND mid=? AND kind=?", *key)
            else:
                s.rows(
                    """UPDATE outbox SET sends=sends+1, unresolved=max(0,unresolved-1),
                  due=?+CASE sends WHEN 0 THEN ? WHEN 1 THEN ? ELSE ? END
                  WHERE peer=? AND mid=? AND kind=? AND expires>?""",
                    now,
                    *RETRY_DELAYS,
                    *key,
                    now,
                )
