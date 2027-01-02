"""Interactive desktop console. Nearby link activity is separate from local inference."""

import time
from dataclasses import dataclass
from typing import ClassVar

import httpx
from rich.text import Text
from textual.app import App, ComposeResult
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.screen import ModalScreen
from textual.widgets import DataTable, Footer, Input, Label, RichLog, Static

from .ai import FAILURE, OFFLINE
from .config import PACKAGE, nearby_id
from .helper import NearbyMonitor, supervise
from .wire import MAX_PAYLOAD

MINT = "#64e5c1"
AMBER = "#ffc875"
DIM = "#94abc2"


class Verification(ModalScreen[str]):
    BINDINGS: ClassVar = [("escape", "reject", "Reject")]

    def __init__(self, phone):
        super().__init__()
        self.phone = phone

    def compose(self):
        with Vertical(id="dialog"):
            yield Label(Text(f"Nearby pairing  /  {self.phone}"))
            yield Input(
                placeholder="Enter code from phone", password=True, max_length=12
            )
            yield Label("Enter to verify   ·   Esc to reject")

    def on_mount(self):
        self.query_one(Input).focus()
        self.set_timer(self.app.service.config["pair_timeout_s"], self.action_reject)

    def action_reject(self):
        self.dismiss("")

    def on_input_submitted(self, event):
        self.dismiss(event.value)


@dataclass
class Phone:
    name: str
    state: str = "Found"
    rx: int = 0
    tx: int = 0


class DashboardMonitor(NearbyMonitor):
    def __init__(self, app):
        super().__init__(app.service.config)
        self.app = app

    async def read_code(self, endpoint):
        return await self.app.push_screen_wait(
            Verification(self.app.phones[endpoint].name)
        )

    def observe(self, event):
        self.app.phone_event(event)

    async def __call__(self, event):
        messages = await super().__call__(event)
        for msg in messages:
            if msg["type"] in ("connect", "accept", "reject"):
                self.app.phone_event(msg)
        return messages


class Dashboard(App):
    BINDINGS: ClassVar = [
        ("f2", "helper", "Toggle Nearby"),
        ("f3", "prompt", "Ask"),
        ("f4", "clear", "Clear view"),
        ("ctrl+q", "quit", "Quit"),
    ]
    CSS_PATH = PACKAGE / "dashboard.tcss"

    def __init__(self, service, helper):
        super().__init__()
        self.service = service
        self.helper = helper
        self.helper_worker = None
        self.phones = {}
        self.model_state = "Checking"
        self.helper_state = "Stopped" if helper.is_file() else "Missing"
        self.completed = 0

    def compose(self) -> ComposeResult:
        yield Static(
            "◉  RIPPLE    /    LOCAL AI     ·     PHONE AI DISABLED", id="brand"
        )
        with Horizontal(id="metrics"):
            for name in ("ollama", "queue", "nearby", "traffic"):
                metric = Static(id=name, classes="metric", markup=False)
                metric.border_title = {
                    "ollama": "Ollama",
                    "queue": "Queue",
                    "nearby": "C++ helper",
                    "traffic": "Link bytes",
                }[name]
                yield metric
        with Horizontal(id="middle"):
            with Vertical(id="phones") as phones:
                phones.border_title = "Nearby endpoints"
                yield Static("No endpoints yet", id="empty")
                yield DataTable(show_cursor=False)
            yield RichLog(
                id="events",
                wrap=True,
                max_lines=self.service.config["activity_lines"],
                markup=False,
                min_width=1,
            )
        with VerticalScroll(id="answer") as answer:
            answer.border_title = "Local reply"
            yield Static(
                "Ask a question below. Only /web sends a query to search providers.",
                markup=False,
                id="reply",
            )
        yield Input(id="query", placeholder="Ask Ollama   /web …   /status   /reset")
        yield Footer()

    def on_mount(self):
        self.events = self.query_one("#events", RichLog)
        self.events.border_title = "Activity"
        self.table = self.query_one(DataTable)
        self.table.add_columns("ID", "Link", "RX", "TX")
        self.empty = self.query_one("#empty", Static)
        self.metrics = {
            k: self.query_one("#" + k, Static)
            for k in ("ollama", "queue", "nearby", "traffic")
        }
        self.answer = self.query_one("#answer", VerticalScroll)
        self.reply = self.query_one("#reply", Static)
        self.entry = self.query_one("#query", Input)
        self.action_prompt()
        for _ in range(self.service.config["workers"]):
            self.run_worker(self.service.worker())
        self.record("Local workers started")
        if self.helper_state == "Missing":
            self.record("Helper missing · build on Windows", AMBER)
        self.refresh_metrics()
        self.set_interval(
            self.service.config["refresh_ms"] / 1000, self.refresh_metrics
        )
        self.set_interval(self.service.config["health_interval_s"], self.check_model)
        self.run_worker(self.check_model())

    def on_resize(self, event):
        self.screen_stack[0].set_class(event.size.width < 86, "small")

    def record(self, message, color=MINT):
        line = Text(time.strftime("%H:%M:%S  "), style=DIM)
        line.append(message, style=color)
        self.events.write(line)

    def refresh_metrics(self):
        s = self.service

        def metric(name, top, bottom, color=MINT):
            self.metrics[name].update(Text.assemble((top, color), "\n", (bottom, DIM)))

        metric(
            "ollama",
            self.model_state,
            s.config["model"],
            MINT if self.model_state == "Ready" else AMBER,
        )
        metric(
            "queue",
            f"{s.waiting()}/{s.config['waiting']} waiting",
            f"{len(s.active)} busy · {self.completed} done",
        )
        online = sum(p.state == "Linked" for p in self.phones.values())
        metric(
            "nearby",
            self.helper_state,
            f"{online} linked",
            MINT if self.helper_state == "Running" else AMBER,
        )
        metric(
            "traffic",
            f"↓ {sum(p.rx for p in self.phones.values())} RX",
            f"↑ {sum(p.tx for p in self.phones.values())} TX",
        )

    async def check_model(self):
        try:
            state = "Ready" if await self.service.ai.model_available() else "No model"
        except (httpx.HTTPError, ValueError, KeyError, TypeError):
            state = "Offline"
        if self.model_state != state:
            self.model_state = state
            self.record("Ollama · " + state, MINT if state == "Ready" else AMBER)
            self.refresh_metrics()

    def action_prompt(self):
        if isinstance(self.screen, Verification):
            return
        self.entry.focus()

    def action_clear(self):
        if isinstance(self.screen, Verification):
            return
        self.events.clear()
        self.reply.update("")
        self.entry.value = ""

    def on_input_submitted(self, event: Input.Submitted):
        if event.input is not self.entry:
            return
        q = event.value.strip()
        if not q:
            return
        if len(q.encode()) > MAX_PAYLOAD:
            self.record(f"Question exceeds {MAX_PAYLOAD:,} bytes", AMBER)
            return
        self.entry.value = ""
        self.run_worker(self.ask(q))

    async def ask(self, q):
        started = time.monotonic()
        self.record("Web request" if q.startswith("/web ") else "Local request")
        self.reply.update("Waiting for reply…")
        result = await self.service.ask(b"dashboard", q)
        self.completed += 1
        self.reply.update(result)
        self.answer.scroll_home(animate=False)
        outcome = (
            "Model failed"
            if FAILURE in result
            else "No web access"
            if result.startswith(OFFLINE)
            else "Answered"
        )
        self.record(
            f"{outcome} · {time.monotonic() - started:.1f}s",
            MINT if outcome == "Answered" else AMBER,
        )
        self.refresh_metrics()

    def started(self):
        self.helper_state = "Running"
        self.record("Nearby helper started")
        self.refresh_metrics()

    def action_helper(self):
        if isinstance(self.screen, Verification):
            return
        if self.helper_worker and not self.helper_worker.is_finished:
            self.helper_worker.cancel()
            self.helper_worker = None
            self.reset_links("Stopped")
        elif not self.helper.is_file():
            self.record("Run helper/build.ps1 on Windows", AMBER)
        else:
            try:
                node = nearby_id(self.service.config)
            except ValueError as error:
                self.record(str(error), AMBER)
                return
            self.helper_worker = self.run_worker(
                supervise(
                    [str(self.helper), node],
                    DashboardMonitor(self),
                    on_start=self.started,
                )
            )

    def reset_links(self, state):
        self.helper_state = state
        self.phones.clear()
        self.table.clear()
        self.empty.display = True
        self.record("Helper · " + state, AMBER)
        self.refresh_metrics()

    def phone_event(self, event):
        kind = event["type"]
        if kind == "stopped":
            self.reset_links("Retrying")
            return
        if kind == "radio_error":
            self.record("Radio setup failed", AMBER)
            return
        states = {
            "found": "Found",
            "connect": "Dialing",
            "initiated": "Verify",
            "accept": "Pending",
            "reject": "Rejected",
            "connected": "Linked",
            "disconnected": "Offline",
            "lost": "Lost",
        }
        if kind not in states and kind not in ("received", "written", "failed"):
            return
        endpoint = event["endpoint"]
        if endpoint not in self.phones:
            self.phones[endpoint] = Phone(endpoint)
        phone = self.phones[endpoint]
        detail = states.get(kind)
        if kind == "received":
            raw = event["raw"]
            phone.rx += len(raw)
            detail = f"RX · {len(raw)} bytes"
        elif kind == "written":
            size = event.get("bytes")
            if type(size) is not int or size < 0:
                self.record(f"{phone.name} · TX size unavailable", AMBER)
                return
            phone.tx += size
            detail = f"TX · {size} bytes"
        elif kind == "failed":
            detail = "TX failed"
        elif kind in ("found", "lost") and phone.state == "Linked":
            return
        else:
            phone.state = detail
        self.record(
            f"{phone.name} · {detail}",
            AMBER if detail in ("TX failed", "Offline", "Rejected") else MINT,
        )
        self.empty.display = False
        self.table.clear()
        for p in self.phones.values():
            self.table.add_row(Text(p.name), p.state, str(p.rx), str(p.tx))
        self.refresh_metrics()
