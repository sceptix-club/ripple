import argparse
import asyncio
import logging
import os
import sqlite3
import time
import tomllib
from contextlib import closing
from logging.handlers import RotatingFileHandler
from pathlib import Path

from .assistant import Assistant, messages, online, request
from .service import Service
from .transport import ble, nearby
from .wire import TrialCodec, peer_id


async def benchmark(ai):
    prompts = Path(__file__).with_name("questions.txt").read_text().splitlines()
    print("question,seconds,tokens_per_second,vram_bytes")
    for index, prompt in enumerate(prompts, 1):
        start = time.monotonic()
        result = await ai.chat(messages([], prompt, []))
        elapsed = time.monotonic() - start
        speed = result["eval_count"] * 1e9 / max(1, result["eval_duration"])
        models = request(ai.config["ollama"].rstrip("/") + "/api/ps")["models"]
        memory = next((m["size_vram"] for m in models if m["name"] == ai.config["model"]), "")
        print(f"{index},{elapsed:.2f},{speed:.2f},{memory}")


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", default="desktop.toml")
    parser.add_argument("--state", type=Path, default=Path("state"))
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--ask")
    modes.add_argument("--benchmark", action="store_true")
    modes.add_argument("--trial", action="store_true")
    args = parser.parse_args()
    config = tomllib.loads(Path(args.config).read_text())
    args.state.mkdir(parents=True, exist_ok=True, mode=0o700)
    logger = logging.getLogger("ripple")
    logger.setLevel(logging.INFO)
    handler = RotatingFileHandler(args.state / "desktop.log", maxBytes=1_000_000, backupCount=4)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    logger.addHandler(handler)
    ai = Assistant(config)
    if args.benchmark:
        await ai.warm()
        return await benchmark(ai)
    with closing(sqlite3.connect(args.state / "desktop.sqlite")) as db:
        if args.ask is not None:
            question = args.ask.strip()
            if not question:
                parser.error("Question required")
            cli = Service(config, db, ai, None, None)
            if question == "/reset":
                with db:
                    db.execute("DELETE FROM history WHERE peer=?", (b"cli",))
                print("Context cleared.")
            elif question == "/status":
                size = db.execute("SELECT count(*) FROM jobs").fetchone()[0]
                print(f"Queue length {size}, internet {'online' if online() else 'offline'}.")
            else:
                answer = await ai.answer(question, cli.history(b"cli"))
                with db:
                    db.execute(
                        "INSERT INTO history VALUES (?,?,?,?)",
                        (b"cli", question, answer, time.time()),
                    )
                print(answer)
            return
        keys = {
            peer_id(peer): bytes.fromhex(os.environ.pop(name))
            for peer, name in config["trial_peers"].items()
        }
        codec = TrialCodec(peer_id(config["node_id"]), keys, db)
        service = Service(config, db, ai, codec, None)
        transport = config["transport"]
        if transport not in ("nearby", "ble"):
            parser.error("Unknown transport")
        async with asyncio.TaskGroup() as group:
            group.create_task(service.maintenance())
            group.create_task(service.status_worker())
            group.create_task(
                nearby(config, service) if transport == "nearby" else ble(config["ble"], service)
            )
            await ai.warm()
            for _ in range(config["workers"]):
                group.create_task(service.worker())


if __name__ == "__main__":
    asyncio.run(main())
