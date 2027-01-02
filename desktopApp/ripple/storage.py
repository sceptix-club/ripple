"""Local protection for question, history and pending delivery contents."""

import os
import stat
from contextlib import contextmanager
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


@contextmanager
def instance_lock(directory):
    """One background consumer per SQLite store. OS releases the lock on exit."""
    with (directory / "service.lock").open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt

                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise RuntimeError("Cannot acquire the desktop service lock") from exc
        yield


def storage_key(directory, *, create):
    path = directory / "content.key"
    if not path.exists() and create:
        key = AESGCM.generate_key(bit_length=256)
        if os.name == "nt":
            import win32crypt

            # User-scoped DPAPI, UI forbidden for unattended startup.
            key = win32crypt.CryptProtectData(key, "Ripple", None, None, None, 1)
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
            f.write(key)
            f.flush()
            os.fsync(f.fileno())
    if os.name != "nt":
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise PermissionError("Expected an owner-only Ripple key file")
    key = path.read_bytes()
    if os.name == "nt":
        import win32crypt

        key = win32crypt.CryptUnprotectData(key, None, None, None, 1)[1]
    return key


class Storage:
    def __init__(self, db):
        self.db = db
        db.execute("PRAGMA secure_delete=ON")
        filename = db.execute("PRAGMA database_list").fetchone()[2]
        if filename:
            protected = (
                db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='protection'"
                ).fetchone()
                and db.execute("SELECT 1 FROM protection").fetchone()
            )
            key = storage_key(Path(filename).parent, create=not protected)
        else:
            # In-memory databases are scoped to a single connection.
            db.execute("CREATE TEMP TABLE IF NOT EXISTS memory_key(key BLOB)")
            with db:
                db.execute(
                    "INSERT INTO memory_key SELECT randomblob(32) WHERE NOT EXISTS (SELECT 1 FROM memory_key)"
                )
            key = db.execute("SELECT key FROM memory_key").fetchone()[0]
        self.cipher = AESGCM(key)
        db.executescript("""
            CREATE TABLE IF NOT EXISTS seen(peer BLOB, mid BLOB, at INTEGER, PRIMARY KEY(peer,mid));
            CREATE INDEX IF NOT EXISTS seen_time ON seen(peer,at);
            CREATE TABLE IF NOT EXISTS jobs(peer BLOB, mid BLOB, question BLOB, at INTEGER,
                remember INTEGER DEFAULT 1, PRIMARY KEY(peer,mid));
            CREATE TABLE IF NOT EXISTS history(peer BLOB, question BLOB, answer BLOB, at INTEGER);
            CREATE INDEX IF NOT EXISTS history_peer ON history(peer);
            CREATE TABLE IF NOT EXISTS outbox(peer BLOB, kind INTEGER, mid BLOB, data BLOB,
                at INTEGER, PRIMARY KEY(peer,kind,mid));
            CREATE TABLE IF NOT EXISTS protection(check_value BLOB);
        """)
        self.migrate()

    def seal(self, context, data):
        nonce = os.urandom(12)
        return nonce + self.cipher.encrypt(nonce, data, context)

    def open(self, context, data):
        return self.cipher.decrypt(data[:12], data[12:], context)

    def migrate(self):
        db = self.db
        with db:
            db.execute("BEGIN IMMEDIATE")
            if "deadline" not in {r[1] for r in db.execute("PRAGMA table_info(outbox)")}:
                db.execute("ALTER TABLE outbox ADD COLUMN deadline INTEGER")
                # Legacy ACKs have no verified DATA deadline. Never renew those receipts.
                db.execute("DELETE FROM outbox WHERE kind=7")
            check = db.execute("SELECT check_value FROM protection").fetchone()
            if check:
                self.open(b"key-check", check[0])
                return
            for peer, mid, question in db.execute("SELECT peer,mid,question FROM jobs"):
                db.execute(
                    "UPDATE jobs SET question=? WHERE peer=? AND mid=?",
                    (self.seal(b"job" + peer + mid, question.encode()), peer, mid),
                )
            for row, peer, q, a in db.execute("SELECT rowid,peer,question,answer FROM history"):
                db.execute(
                    "UPDATE history SET question=?,answer=? WHERE rowid=?",
                    (self.seal(b"q" + peer, q.encode()), self.seal(b"a" + peer, a.encode()), row),
                )
            for row, peer, mid, data in db.execute(
                "SELECT rowid,peer,mid,data FROM outbox WHERE kind=6"
            ):
                db.execute(
                    "UPDATE outbox SET data=? WHERE rowid=?",
                    (self.seal(b"reply" + peer + mid, data), row),
                )
            db.execute("INSERT INTO protection VALUES (?)", (self.seal(b"key-check", b""),))
        db.execute("VACUUM")

    def remember(self, peer, question, answer, now):
        self.db.execute(
            "INSERT INTO history VALUES (?,?,?,?)",
            (
                peer,
                self.seal(b"q" + peer, question.encode()),
                self.seal(b"a" + peer, answer.encode()),
                now,
            ),
        )
        self.db.execute(
            """DELETE FROM history WHERE peer=? AND rowid NOT IN
                         (SELECT rowid FROM history WHERE peer=? ORDER BY rowid DESC LIMIT 6)""",
            (peer, peer),
        )

    def history(self, peer, since):
        rows = self.db.execute(
            """SELECT question,answer FROM history WHERE peer=? AND at>?
            ORDER BY rowid DESC LIMIT 6""",
            (peer, since),
        )
        return [
            (self.open(b"q" + peer, q).decode(), self.open(b"a" + peer, a).decode())
            for q, a in list(rows)[::-1]
        ]
