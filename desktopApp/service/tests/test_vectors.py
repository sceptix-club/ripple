"""Shared Kotlin/Python fixtures. Synthetic keys and AAD only."""

import unittest
from pathlib import Path

from ripple_service.session import Session
from ripple_service.wire import Frame, Kind, decode


def vectors():
    ids = [bytes([i]) * 16 for i in range(1, 5)]
    tx = Session(bytes(range(32)), bytes(range(32, 64)))
    for kind, text in [(Kind.DATA, b"hello"), (Kind.ACK, b"")]:
        payload = tx.seal(text, b"fixture")
        yield Frame(kind, payload, *ids, 100, 700)


class VectorTests(unittest.TestCase):
    def test_kotlin_frames_and_transport(self):
        lines = Path(__file__).with_name("vectors.hex").read_text().splitlines()
        self.assertEqual(len(lines), 2)
        rx = Session(bytes(range(32, 64)), bytes(range(32)))
        for frame, line in zip(vectors(), lines, strict=True):
            self.assertEqual(frame.encode(100).hex(), line)
            decoded = decode(bytes.fromhex(line), 100)
            self.assertEqual(decoded, frame)
            self.assertEqual(
                rx.open(decoded.payload, b"fixture"),
                b"hello" if frame.kind == Kind.DATA else b"",
            )
