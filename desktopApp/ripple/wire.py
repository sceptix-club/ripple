"""Mesh F6 framing and a desktop-only encrypted trial adapter."""

import hashlib
import hmac
import os
import struct
import time

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

DATA, ACK = 6, 7
HEADER = struct.Struct(">IBB16s16s16s16sIIB")
CONTROL = struct.Struct(">IBB")


def peer_id(value):
    raw = bytes.fromhex(value)
    if len(raw) != 16 or raw.hex() != value:
        raise ValueError("Expected a 16-byte PeerID")
    return raw


def control(kind, body):
    return CONTROL.pack(2 + len(body), 1, kind) + body


def proof(key, first, second):
    return hmac.digest(key, b"ripple-link-trial" + first + second, "sha256")


class TrialCodec:
    """Provision a unique trial secret per pair. Never reuse it after DB loss."""

    def __init__(self, local, keys, db):
        if (
            len(local) != 16
            or local in keys
            or not keys
            or any(len(peer) != 16 or len(key) != 32 for peer, key in keys.items())
            or len(set(keys.values())) != len(keys)
        ):
            raise ValueError("Configure distinct trial peer keys before enabling transport")
        self.local, self.keys, self.db = local, keys, db
        db.execute(
            "CREATE TABLE IF NOT EXISTS counters (id BLOB PRIMARY KEY, n INTEGER, mask BLOB)"
        )

    def cipher(self, peer, sender, recipient):
        key = hmac.digest(self.keys[peer], b"ripple-trial" + sender + recipient, "sha256")
        return hashlib.sha256(key).digest(), ChaCha20Poly1305(key)

    def encode(self, peer, kind, mid, data, now=None, *, deadline=None):
        now = int(time.time()) if now is None else now
        end = now + 600 if deadline is None else min(now + 600, int(deadline))
        if end <= now:
            raise ValueError("Expired frame")
        size = HEADER.size + 24 + len(data)
        if size > 8196 or len(mid) != 16 or kind not in (DATA, ACK):
            raise ValueError("Invalid frame")
        header = HEADER.pack(size - 4, 1, kind, self.local, peer, mid, os.urandom(16), now, end, 3)
        ident, cipher = self.cipher(peer, self.local, peer)
        with self.db:
            n = self.db.execute(
                """INSERT INTO counters VALUES (?,1,NULL)
                ON CONFLICT(id) DO UPDATE SET n=n+1 RETURNING n""",
                (ident,),
            ).fetchone()[0]
            if n >= 2**32:
                raise ValueError("Rotate trial key")
        counter = n.to_bytes(8, "little")
        return header + counter + cipher.encrypt(bytes(4) + counter, data, header[4:-1])

    def decode(self, packet, now=None):
        with self.db:
            decoded = self.decode_in_transaction(packet, now)
            return decoded[:4] if decoded else None

    def decode_in_transaction(self, packet, now=None):
        """Caller commits replay state together with durable delivery."""

        now = int(time.time()) if now is None else now
        if not HEADER.size + 24 <= len(packet) <= 8196:
            return None
        length, version, kind, src, dst, mid, _, start, end, hops = HEADER.unpack_from(packet)
        if (
            length != len(packet) - 4
            or version != 1
            or kind not in (DATA, ACK)
            or dst != self.local
            or src not in self.keys
            or hops > 3
            or not 1 <= end - start <= 600
            or start > now + 60
            or end <= now
        ):
            return None
        ident, cipher = self.cipher(src, src, dst)
        counter = packet[HEADER.size : HEADER.size + 8]
        n = int.from_bytes(counter, "little")
        if n >= 2**32:
            return None
        try:
            data = cipher.decrypt(
                bytes(4) + counter, packet[HEADER.size + 8 :], packet[4 : HEADER.size - 1]
            )
        except InvalidTag:
            return None
        if (kind == ACK and data) or (kind == DATA and not data):
            return None
        row = self.db.execute("SELECT n,mask FROM counters WHERE id=?", (ident,)).fetchone()
        high, mask = (row[0], int.from_bytes(row[1])) if row else (0, 0)
        if n > high:
            mask = (mask << min(n - high, 64)) & (2**64 - 1)
            high = n
        if high - n >= 64 or mask & (1 << (high - n)):
            return None
        mask |= 1 << (high - n)
        self.db.execute(
            "INSERT OR REPLACE INTO counters VALUES (?,?,?)", (ident, high, mask.to_bytes(8))
        )
        return src, kind, mid, data, end
