"""Encrypt desktop questions and answers before SQLite writes them."""

import os
import stat
from contextlib import contextmanager
from pathlib import Path

from cryptography.hazmat.primitives.ciphers.aead import AESGCM


@contextmanager
def instance_lock(path):
    """One background consumer per SQLite store. OS releases the lock on exit."""
    with Path(str(path) + ".lock").open("a+b") as handle:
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


def storage_key(path, *, create):
    if not path.exists() and create:
        key = AESGCM.generate_key(bit_length=256)
        if os.name == "nt":
            import win32crypt

            # User-scoped DPAPI, UI forbidden for unattended startup.
            key = win32crypt.CryptProtectData(key, "Ripple", None, None, None, 1)
        with os.fdopen(
            os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as f:
            f.write(key)
            f.flush()
            os.fsync(f.fileno())
    if os.name != "nt":
        info = path.lstat()
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise PermissionError("Expected an owner-only Ripple key file")
    key = path.read_bytes()
    if os.name == "nt":
        import win32crypt

        key = win32crypt.CryptUnprotectData(key, None, None, None, 1)[1]
    return key


class Storage:
    def __init__(self, db):
        filename = db.execute("PRAGMA database_list").fetchone()[2]
        db.execute("CREATE TABLE IF NOT EXISTS protection(check_value BLOB)")
        with db:
            db.execute("BEGIN IMMEDIATE")
            check = db.execute("SELECT check_value FROM protection").fetchone()
            key = (
                storage_key(Path(filename + ".key"), create=check is None)
                if filename
                else AESGCM.generate_key(bit_length=256)
            )
            self.cipher = AESGCM(key)
            if check:
                self.read(b"check", check[0])
                return
            for row in db.execute("SELECT id,question,answer,sender,mid FROM jobs"):
                db.execute(
                    "UPDATE jobs SET question=?,answer=? WHERE id=?",
                    (
                        self.write(b"q" + row[3] + row[4], row[1]),
                        self.write(b"a" + row[3] + row[4], row[2]),
                        row[0],
                    ),
                )
            db.execute(
                "INSERT INTO protection VALUES (?)", (self.write(b"check", "Ripple"),)
            )
        db.execute("PRAGMA wal_checkpoint(TRUNCATE)")

    def write(self, field, text):
        if text is None:
            return None
        nonce = os.urandom(12)
        return nonce + self.cipher.encrypt(nonce, text.encode(), field)

    def read(self, field, value):
        if value is None:
            return None
        return self.cipher.decrypt(value[:12], value[12:], field).decode()
