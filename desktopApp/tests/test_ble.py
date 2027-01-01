import asyncio
import sqlite3
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from ripple.service import Service
from ripple.transport import Fragments, ble, chunks
from ripple.wire import ACK, DATA, TrialCodec, control, proof


class Bluetooth(unittest.IsolatedAsyncioTestCase):
    async def test_scan_notify_and_write(self):
        phone, desktop = bytes([1]) * 16, bytes([2]) * 16
        key = bytes(range(32))
        local = sqlite3.connect(":memory:")
        mobile = sqlite3.connect(":memory:")
        self.addCleanup(local.close)
        self.addCleanup(mobile.close)
        codec = TrialCodec(desktop, {phone: key}, local)
        remote = TrialCodec(phone, {desktop: key}, mobile)
        cfg = {"workers": 1, "waiting": 20, "per_sender": 2}
        assistant = SimpleNamespace(answer=AsyncMock(return_value="reply" * 100))
        service = Service(cfg, local, assistant, codec, None)
        options = {"service": "mesh", "write": "in", "notify": "out"}
        device = SimpleNamespace(address="test")
        sent = asyncio.Queue()
        received = Fragments()
        connected = asyncio.Event()
        client = AsyncMock()
        client.__aenter__.return_value = client
        client.mtu_size = 183
        client.is_connected = True

        async def scan(timeout, service_uuids):
            self.assertEqual(service_uuids, ["mesh"])
            if connected.is_set():
                await asyncio.Future()
            connected.set()
            return [device]

        async def write(uuid, fragment, response):
            self.assertTrue(response)
            self.assertEqual(uuid, "in")
            self.assertLessEqual(len(fragment), 180)
            packet = received.add(fragment)
            if packet:
                sent.put_nowait(packet)

        def notify(packet):
            uuid, callback = client.start_notify.call_args.args
            self.assertEqual(uuid, "out")
            for part in chunks(packet):
                callback(None, part)

        client.write_gatt_char.side_effect = write
        with (
            patch("bleak.BleakScanner.discover", scan),
            patch("bleak.BleakClient", return_value=client),
        ):
            tasks = [
                asyncio.create_task(ble(options, service)),
                asyncio.create_task(service.worker()),
            ]
            try:
                async with asyncio.timeout(4):
                    local_hello = await sent.get()
                    hello = control(1, phone + bytes(17))
                    notify(hello)
                    self.assertEqual(await sent.get(), control(2, proof(key, local_hello, hello)))
                    notify(control(2, proof(key, hello, local_hello)))
                    notify(remote.encode(desktop, DATA, bytes(16), b"hello"))
                    self.assertEqual(
                        remote.decode(await sent.get()), (desktop, ACK, bytes(16), b"")
                    )
                    _, kind, mid, text = remote.decode(await sent.get())
                    self.assertEqual((kind, text), (DATA, b"Re: hello\n" + b"reply" * 100))
                    notify(remote.encode(desktop, ACK, mid, b""))
                    self.assertIsNone(local.execute("SELECT 1 FROM outbox WHERE kind=6").fetchone())
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
        self.assertFalse(service.links)
