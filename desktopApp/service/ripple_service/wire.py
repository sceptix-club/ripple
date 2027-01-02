"""F6. A routed frame seen on the first link already spent one hop."""

import secrets
from dataclasses import dataclass
from enum import IntEnum
from struct import Struct


class Kind(IntEnum):
    HELLO = 1
    AUTH = 2
    PING = 3
    PONG = 4
    LEAVE = 5
    DATA = 6
    ACK = 7


PREFIX = Struct(">IBB")
ROUTE = Struct(">16s16s16s16sIIB")
ID_BYTES = 16
MAX_FRAME = 8196
ROUTED_HEADER = PREFIX.size + ROUTE.size
MAX_PAYLOAD = MAX_FRAME - ROUTED_HEADER
MAX_LIFETIME = 600
FIRST_LINK_HOPS = 3


@dataclass(frozen=True)
class Frame:
    kind: Kind
    payload: bytes
    source: bytes = b""
    destination: bytes = b""
    message: bytes = b""
    attempt: bytes = b""
    created: int = 0
    expires: int = 0
    hops: int = FIRST_LINK_HOPS

    def encode(self, now):
        body = self.payload
        if self.kind in (Kind.DATA, Kind.ACK):
            ids = self.source, self.destination, self.message, self.attempt
            if (
                any(len(i) != ID_BYTES for i in ids)
                or not 0 <= self.hops <= FIRST_LINK_HOPS
                or not 0 <= self.created < self.expires <= 0xFFFFFFFF
            ):
                raise ValueError("invalid route")
            body = ROUTE.pack(*ids, self.created, self.expires, self.hops) + body
        if len(body) > MAX_FRAME - PREFIX.size:
            raise ValueError("frame too large")
        wire = PREFIX.pack(len(body) + 2, 1, self.kind) + body
        decode(wire, now)
        return wire


def decode(raw, now):
    if not PREFIX.size <= len(raw) <= MAX_FRAME:
        raise ValueError("size")
    length, version, k = PREFIX.unpack_from(raw)
    if version != 1 or length != len(raw) - 4:
        raise ValueError("prefix")
    kind = Kind(k)
    body = raw[PREFIX.size :]
    if kind in (Kind.DATA, Kind.ACK):
        if len(body) <= ROUTE.size:
            raise ValueError("empty route")
        frame = Frame(kind, body[ROUTE.size :], *ROUTE.unpack_from(body))
        if (
            frame.hops > FIRST_LINK_HOPS
            or not 1 <= frame.expires - frame.created <= MAX_LIFETIME
            or frame.created > now + 60
            or frame.expires <= now
        ):
            raise ValueError("invalid lifetime or hops")
        return frame
    sizes = {Kind.HELLO: 33, Kind.PING: 4, Kind.PONG: 4, Kind.LEAVE: 0}
    if (kind == Kind.AUTH and not body) or len(body) != sizes.get(kind, len(body)):
        raise ValueError("control size")
    return Frame(kind, body)


def hello(node):
    if len(node) != ID_BYTES:
        raise ValueError("peer ID")
    return Frame(Kind.HELLO, node + b"\x04" + secrets.token_bytes(ID_BYTES))
