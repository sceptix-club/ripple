import asyncio
import base64
import json
import logging
import os
import time
from contextlib import suppress
from pathlib import Path


async def nearby(config, service):
    delay = 1
    while True:
        process = None
        started = time.monotonic()
        try:
            process = await asyncio.create_subprocess_exec(
                str(Path(config["helper"]).resolve()),
                service.codec.local.hex(),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                limit=16384,
            )

            def send(endpoint, packet, stream=process.stdin):
                line = {
                    "type": "send",
                    "endpoint": endpoint,
                    "packet": base64.b64encode(packet).decode(),
                }
                if stream.is_closing() or stream.transport.get_write_buffer_size() >= 256 * 1024:
                    stream.close()
                    return
                stream.write(json.dumps(line).encode() + b"\n")

            def disconnect(endpoint, stream=process.stdin):
                line = {"type": "disconnect", "endpoint": endpoint}
                stream.write(json.dumps(line).encode() + b"\n")

            service.close_link = disconnect
            service.send = send
            while line := await process.stdout.readline():
                try:
                    event = json.loads(line)
                    endpoint = event["endpoint"]
                    if not isinstance(endpoint, str) or not 1 <= len(endpoint) <= 64:
                        continue
                    kind = event["type"]
                    packet = (
                        base64.b64decode(event["packet"], validate=True)
                        if kind == "received"
                        else None
                    )
                except (ValueError, TypeError, KeyError):
                    continue
                if kind == "connected":
                    service.connected(endpoint)
                elif kind == "disconnected":
                    service.disconnected(endpoint)
                elif packet:
                    service.receive(endpoint, packet)
                await asyncio.wait_for(process.stdin.drain(), 10)
        except (OSError, ValueError) as exc:
            logging.getLogger(__name__).warning("helper error %s", type(exc).__name__)
        finally:
            for endpoint in list(service.links):
                service.disconnected(endpoint)
            if process and process.returncode is None:
                with suppress(ProcessLookupError):
                    process.kill()
                await process.wait()
        if time.monotonic() - started > 30:
            delay = 1
        logging.getLogger(__name__).warning("helper exited, restarting in %ds", delay)
        await asyncio.sleep(delay)
        delay = min(delay * 2, 60)


def chunks(packet, size=174):
    transfer = os.urandom(4)
    total = (len(packet) + size - 1) // size
    if not 1 <= total <= 255:
        raise ValueError("BLE MTU too small for this packet")
    for i in range(total):
        yield transfer + bytes((i, total)) + packet[i * size : (i + 1) * size]


class Fragments:
    def __init__(self):
        self.pending = {}

    def add(self, fragment):
        if not 7 <= len(fragment) <= 180:
            return
        key = bytes(fragment[:4])
        index, total = fragment[4:6]
        now = time.monotonic()
        self.pending = {k: v for k, v in self.pending.items() if v[0] > now}
        if index >= total or (key not in self.pending and len(self.pending) >= 8):
            return
        _, expected, parts = self.pending.setdefault(key, (now + 30, total, {}))
        if expected != total:
            return
        parts[index] = bytes(fragment[6:])
        if sum(map(len, parts.values())) > 8196:
            del self.pending[key]
        elif len(parts) == total:
            del self.pending[key]
            return b"".join(parts[i] for i in range(total))


async def ble(options, service):
    from bleak import BleakClient, BleakScanner
    from bleak.exc import BleakError

    if not all(options.get(key) for key in ("service", "write", "notify")):
        raise ValueError("Configure the agreed BLE UUIDs")
    writers = {}

    def send(endpoint, packet):
        queue = writers.get(endpoint)
        if queue is None:
            return
        if queue.full():
            # Reconnect to replay durable entries instead of growing RAM indefinitely.
            service.disconnected(endpoint)
            return
        queue.put_nowait(packet)

    service.send = send

    async def link(device):
        endpoint = device.address
        fragments = Fragments()

        def receive(_, fragment):
            packet = fragments.add(fragment)
            if packet:
                service.receive(endpoint, packet)

        try:
            async with BleakClient(device) as client:
                writers[endpoint] = asyncio.Queue(maxsize=32)
                await client.start_notify(options["notify"], receive)
                service.connected(endpoint)
                while client.is_connected and endpoint in service.links:
                    try:
                        packet = await asyncio.wait_for(writers[endpoint].get(), 1)
                    except TimeoutError:
                        continue
                    for chunk in chunks(packet, min(174, client.mtu_size - 9)):
                        await asyncio.wait_for(
                            client.write_gatt_char(options["write"], chunk, response=True), 10
                        )
        except (BleakError, OSError, ValueError, RuntimeError) as exc:
            logging.getLogger(__name__).warning("BLE link failed %s", type(exc).__name__)
        finally:
            service.disconnected(endpoint)
            writers.pop(endpoint, None)

    tasks = {}
    async with asyncio.TaskGroup() as group:
        while True:
            try:
                devices = await BleakScanner.discover(timeout=5, service_uuids=[options["service"]])
            except (BleakError, OSError) as exc:
                logging.getLogger(__name__).warning("BLE scan failed %s", type(exc).__name__)
                await asyncio.sleep(5)
                continue
            tasks = {k: v for k, v in tasks.items() if not v.done()}
            for device in devices:
                if device.address not in tasks and len(tasks) < 16:
                    tasks[device.address] = group.create_task(link(device))
