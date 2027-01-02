"""Phone service wiring. Only start with the agreed Security adapter."""

import asyncio
import logging
import secrets
from typing import Protocol

from .delivery import Delivery, Identity
from .helper import send, supervise
from .jobs import Service
from .wire import ID_BYTES, Frame, Kind, decode, hello

log = logging.getLogger(__name__)


class Security(Identity, Protocol):
    def link_commands(self, event: dict) -> list[dict]:
        """Manage discovery, connection direction and Nearby token verification."""
        ...

    def authenticate(self, endpoint: str, frame: Frame) -> list[Frame]:
        """Process HELLO/AUTH. Raise ValueError on rejected proof."""
        ...

    def verified(self, endpoint: str) -> bool: ...
    def disconnected(self, endpoint: str) -> None: ...


class Endpoint:
    def __init__(self, service, node, security: Security):
        self.security = security
        self.config = service.config
        self.delivery = Delivery(service, node, security)
        self.links = set()
        self.rounds = {}

    def remove(self, endpoint):
        self.links.discard(endpoint)
        self.security.disconnected(endpoint)
        for attempt in list(self.rounds):
            self.complete(endpoint, attempt, False)

    def complete(self, endpoint, attempt, success):
        targets = self.rounds.get(attempt)
        if not targets or endpoint not in targets:
            return
        targets.remove(endpoint)
        if success:
            self.delivery.written(attempt)
        elif not targets:
            self.delivery.failed(attempt)
        if success or not targets:
            self.rounds.pop(attempt)

    async def __call__(self, event):
        endpoint = event["endpoint"]
        kind = event["type"]
        now = int(self.delivery.service.clock())
        commands = []
        if kind == "stopped":
            # A helper crash can lose successful callbacks. Leave those writes
            # unresolved in SQLite, unlike an explicit transport failure.
            self.rounds.clear()
            self.delivery.pending.clear()
            for peer in list(self.links):
                self.remove(peer)
        elif kind == "disconnected":
            self.remove(endpoint)
        elif kind == "connected":
            if endpoint in self.links:
                self.remove(endpoint)
            self.links.add(endpoint)
            commands.append(
                send(
                    endpoint,
                    hello(self.delivery.node).encode(now),
                    secrets.token_bytes(ID_BYTES),
                )
            )
        elif kind == "received" and endpoint in self.links:
            try:
                frame = decode(event["raw"], now)
                if frame.kind in (Kind.HELLO, Kind.AUTH):
                    for response in self.security.authenticate(endpoint, frame):
                        if response.kind not in (Kind.HELLO, Kind.AUTH):
                            raise ValueError("unexpected control")
                        commands.append(
                            send(
                                endpoint,
                                response.encode(now),
                                secrets.token_bytes(ID_BYTES),
                            )
                        )
                elif not self.security.verified(endpoint):
                    raise ValueError("unverified")
                elif frame.kind == Kind.LEAVE:
                    self.remove(endpoint)
                    return [{"type": "disconnect", "endpoint": endpoint}]
                elif frame.kind == Kind.PING:
                    commands.append(
                        send(
                            endpoint,
                            Frame(Kind.PONG, frame.payload).encode(now),
                            secrets.token_bytes(ID_BYTES),
                        )
                    )
                elif frame.kind in (Kind.DATA, Kind.ACK):
                    try:
                        self.delivery.receive(event["raw"])
                    except ValueError:
                        # A relay may be forwarding an invalid third-party envelope.
                        log.warning("dropped invalid envelope")
            except ValueError:
                log.warning("rejected frame")
                self.remove(endpoint)
                return [{"type": "disconnect", "endpoint": endpoint}]
        elif kind in ("written", "failed"):
            self.complete(endpoint, bytes.fromhex(event["attempt"]), kind == "written")
        else:
            commands.extend(self.security.link_commands(event))
        verified = [peer for peer in self.links if self.security.verified(peer)]
        for attempt, peer, raw in self.delivery.dispatch(verified):
            self.rounds.setdefault(attempt, set()).add(peer)
            commands.append(send(peer, raw, attempt))
        self.rounds = {
            k: v for k, v in self.rounds.items() if k in self.delivery.pending
        }
        return commands


async def serve(path, config, ai, command, security: Security):
    with Service.open(path, config, ai) as service:
        handler = Endpoint(service, bytes.fromhex(config["node_id"]), security)
        await ai.warm()
        async with asyncio.TaskGroup() as group:
            for _ in range(config["workers"]):
                group.create_task(service.worker())
            await supervise(command, handler)
