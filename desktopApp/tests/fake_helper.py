"""Synthetic phone using the real service's JSON-lines subprocess boundary."""

import base64
import json
import sqlite3
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ripple.wire import ACK, DATA, TrialCodec, control, proof

pc = bytes.fromhex(sys.argv[1])
phone = bytes([2]) * 16
key = bytes(range(32))
codec = TrialCodec(phone, {pc: key}, sqlite3.connect(":memory:"))


def emit(packet):
    print(
        json.dumps(
            {"type": "received", "endpoint": "test", "packet": base64.b64encode(packet).decode()}
        ),
        flush=True,
    )


def read():
    row = json.loads(input())
    assert row["type"] == "send" and row["endpoint"] == "test"
    return base64.b64decode(row["packet"])


# Exit on the first start to force supervisor recovery.
marker = Path(sys.argv[2])
if not marker.exists():
    marker.touch()
    sys.exit(1)
print(json.dumps({"type": "connected", "endpoint": "test"}), flush=True)
remote = read()
hello = control(1, phone + bytes(17))
emit(hello)
assert read() == control(2, proof(key, remote, hello))
emit(control(2, proof(key, hello, remote)))
mid = bytes(16)
emit(codec.encode(pc, DATA, mid, b"test question"))
assert codec.decode(read()) == (pc, ACK, mid, b"")
sender, kind, rid, content = codec.decode(read())
assert (sender, kind, content) == (pc, DATA, b"Re: test question\nlocal response")
emit(codec.encode(pc, ACK, rid, b""))
input()
