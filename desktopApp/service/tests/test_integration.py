"""Use a real helper subprocess and simulated Security and Ollama responses."""

import asyncio
import base64
import json
import sys
import time
import unittest
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock

import httpx

from ripple_service.ai import AI
from ripple_service.helper import supervise
from ripple_service.jobs import Service
from ripple_service.runtime import Endpoint
from ripple_service.wire import Frame, Kind, decode

PC = b"d" * 16
PHONE = b"p" * 16


def helper(marker):
    # The supervisor must recover from a child that exits before connecting.
    if not marker.exists():
        marker.touch()
        return

    def emit(kind, **fields):
        print(json.dumps({"type": kind, "endpoint": "radio", **fields}), flush=True)

    def send(frame):
        emit(
            "received", packet=base64.b64encode(frame.encode(int(time.time()))).decode()
        )

    def read():
        cmd = json.loads(input())
        assert cmd["type"] == "send" and cmd["endpoint"] == "radio"
        packet = decode(base64.b64decode(cmd["packet"]), int(time.time()))
        emit("written", attempt=cmd["attempt"])
        return packet

    emit("connected")
    assert read().kind == Kind.HELLO
    send(Frame(Kind.AUTH, b"fixture"))
    now = int(time.time())
    request = Frame(
        Kind.DATA, b"question", PHONE, PC, b"q" * 16, b"a" * 16, now, now + 600
    )
    send(request)
    receipt = read()
    assert (receipt.kind, receipt.message, receipt.payload) == (
        Kind.ACK,
        request.message,
        b"receipt",
    )
    reply = read()
    assert (reply.kind, reply.source, reply.destination) == (Kind.DATA, PC, PHONE)
    assert (
        reply.message != request.message
        and reply.payload == b"Re: question\nlocal answer"
    )
    send(
        replace(
            request,
            kind=Kind.ACK,
            payload=b"confirmed",
            message=reply.message,
            attempt=b"b" * 16,
            created=reply.created,
            expires=reply.expires,
        )
    )
    input()


class IntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_helper_restart_to_ollama_and_final_receipt(self):
        calls = []

        def ollama(request):
            self.assertEqual(request.url.path, "/api/chat")
            body = json.loads(request.content)
            calls.append(body["messages"][-1]["content"])
            return httpx.Response(200, json={"message": {"content": "local answer"}})

        ai = AI({})
        await ai.client.aclose()
        ai.client = httpx.AsyncClient(transport=httpx.MockTransport(ollama))
        self.addAsyncCleanup(ai.client.aclose)
        security = Mock()
        security.verified.return_value = False

        def authenticate(endpoint, frame):
            self.assertEqual(frame, Frame(Kind.AUTH, b"fixture"))
            security.verified.return_value = True
            return []

        security.authenticate.side_effect = authenticate
        security.link_commands.return_value = []
        security.verified_question.side_effect = lambda f: f.payload.decode()
        security.receipt.return_value = b"receipt"
        security.seal_reply.side_effect = lambda *args: args[-1].encode()
        security.verified_receipt.side_effect = lambda f: f.payload == b"confirmed"
        with (
            TemporaryDirectory() as directory,
            Service.open(Path(directory) / "test.sqlite", {}, ai) as service,
        ):
            endpoint = Endpoint(service, PC, security)
            command = [
                sys.executable,
                "-m",
                "tests.test_integration",
                str(Path(directory) / "started"),
            ]
            async with asyncio.TaskGroup() as tasks:
                worker = tasks.create_task(service.worker())
                child = tasks.create_task(supervise(command, endpoint))
                async with asyncio.timeout(12):
                    while not service.rows(
                        "SELECT 1 FROM jobs WHERE state='done'"
                    ).fetchone():
                        await asyncio.sleep(0.05)
                child.cancel()
                worker.cancel()
            self.assertEqual(calls, ["question"])
            self.assertIsNone(service.rows("SELECT 1 FROM outbox").fetchone())


if __name__ == "__main__":
    helper(Path(sys.argv[1]))
