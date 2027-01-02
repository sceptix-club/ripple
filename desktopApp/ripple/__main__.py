import argparse
import asyncio
import logging
import os
import sqlite3
import time
import tomllib
from contextlib import closing, nullcontext
from logging.handlers import RotatingFileHandler
from pathlib import Path

from .assistant import Assistant, messages, online, request
from .config import provision, trial_keys, validate
from .service import Service
from .storage import instance_lock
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
    modes.add_argument(
        "--check", action="store_true", help="Validate network configuration without connecting"
    )
    if os.name == "nt":
        modes.add_argument(
            "--provision", action="store_true", help="Store trial keys for the Windows startup task"
        )
    args = parser.parse_args()
    try:
        config = tomllib.loads(Path(args.config).read_text(encoding="utf-8"))
        installing = getattr(args, "provision", False)
        validate(config, args.trial or args.check or installing)
        if installing:
            provision(config, args.state)
            return
        if args.trial or args.check:
            keys = trial_keys(config, args.state)
            if len(set(keys.values())) != len(keys):
                raise ValueError("Each peer needs a separate trial key")
    except (KeyError, OSError, ValueError, AttributeError, TypeError) as exc:
        parser.error(str(exc))
    if args.check:
        print("Network configuration validated. Radio connectivity requires a separate check.")
        return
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
    lock = instance_lock(args.state) if args.trial else nullcontext()
    with lock, closing(sqlite3.connect(args.state / "desktop.sqlite")) as db:
        if args.ask is not None:
            question = args.ask.strip()
            if not question or len(question.encode()) > 3200:
                parser.error("Supply a question up to 3,200 UTF-8 bytes")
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
                    cli.store.remember(b"cli", question, answer, time.time())
                print(answer)
            return
        codec = TrialCodec(peer_id(config["node_id"]), keys, db)
        service = Service(config, db, ai, codec, None)
        transport = config["transport"]
        async with asyncio.TaskGroup() as group:
            group.create_task(service.run())
            group.create_task(
                nearby(config, service) if transport == "nearby" else ble(config["ble"], service)
            )


if __name__ == "__main__":
    asyncio.run(main())
