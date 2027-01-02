"""Transport primitive only. Keys must come from a fresh verified Noise split."""

from time import monotonic

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import ChaCha20Poly1305

# Security's Noise transport framing and session limits.
SESSION_SECONDS = 24 * 60 * 60
MESSAGE_LIMIT = 2**32
REPLAY_WINDOW = 64
COUNTER_BYTES = 8
NONCE_PREFIX = bytes(4)
TAG_BYTES = 16


class Session:
    def __init__(self, tx, rx, clock=monotonic):
        if tx == rx:
            raise ValueError("distinct directional keys required")
        self.tx = ChaCha20Poly1305(tx)
        self.rx = ChaCha20Poly1305(rx)
        self.clock = clock
        self.deadline = clock() + SESSION_SECONDS
        self.sent = 0
        self.high = -1
        self.window = 0

    def check(self, n):
        if self.clock() >= self.deadline or n >= MESSAGE_LIMIT:
            raise ValueError("rekey required")

    def seal(self, plain, aad):
        self.check(self.sent)
        counter = self.sent.to_bytes(COUNTER_BYTES, "little")
        self.sent += 1
        return counter + self.tx.encrypt(NONCE_PREFIX + counter, plain, aad)

    def open(self, packet, aad):
        if len(packet) < COUNTER_BYTES + TAG_BYTES:
            raise ValueError("truncated")
        n = int.from_bytes(packet[:COUNTER_BYTES], "little")
        self.check(n)
        try:
            plain = self.rx.decrypt(
                NONCE_PREFIX + packet[:COUNTER_BYTES], packet[COUNTER_BYTES:], aad
            )
        except InvalidTag as error:
            raise ValueError("invalid envelope") from error
        delta = self.high - n
        if delta >= REPLAY_WINDOW or (delta >= 0 and self.window & (1 << delta)):
            raise ValueError("replay")
        if delta < 0:
            self.window = (self.window << min(REPLAY_WINDOW, -delta)) & (
                (1 << REPLAY_WINDOW) - 1
            )
            self.high = n
        self.window |= 1 << max(delta, 0)
        return plain
