import argparse
import asyncio
import logging
import time
from logging.handlers import RotatingFileHandler
from pathlib import Path

from .ai import AI
from .config import ROOT, benchmark_questions, load_config, nearby_id
from .helper import NearbyMonitor, supervise
from .jobs import Service


async def run(args):
    try:
        config = load_config(args.config, args.model)
        if args.mode == "benchmark":
            questions = benchmark_questions(config)
        if args.mode == "nearby":
            node = nearby_id(config)
    except (ValueError, OSError) as error:
        raise SystemExit(str(error)) from error
    state = ROOT / config["state_dir"]
    state.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("ripple_service")
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(
        RotatingFileHandler(
            state / "desktop.log",
            maxBytes=config["log_bytes"],
            backupCount=config["log_backups"],
        )
    )
    if args.mode == "serve":
        raise SystemExit(
            "Phone service disabled pending verified AUTH, enrollment and receipt contracts."
        )
    if args.mode == "nearby":
        if not (ROOT / config["helper"]).is_file():
            raise SystemExit("Build the Nearby helper first.")
        return await supervise(
            [str(ROOT / config["helper"]), node], NearbyMonitor(config)
        )
    ai = AI(config)
    try:
        if args.mode == "tui":
            from .dashboard import Dashboard

            with Service.open(state / "dashboard.sqlite", config, ai) as service:
                await Dashboard(service, ROOT / config["helper"]).run_async()
            return
        if args.mode == "benchmark":
            await ai.warm()
            for i, q in enumerate(questions, 1):
                start = time.monotonic()
                a = await ai.answer(q, [])
                elapsed = time.monotonic() - start
                print(
                    i,
                    round(elapsed, 2),
                    "seconds",
                    await ai.vram(),
                    "MiB VRAM",
                    q,
                    a,
                    flush=True,
                )
            return
        with Service.open(state / "cli.sqlite", config, ai) as service:
            async with asyncio.TaskGroup() as group:
                workers = [
                    group.create_task(service.worker())
                    for _ in range(config["workers"])
                ]
                if args.mode == "chat":
                    await ai.warm()
                try:
                    while True:
                        q = (
                            args.question
                            if args.mode == "ask"
                            else await asyncio.to_thread(input, "> ")
                        )
                        if not q.strip():
                            break
                        print(await service.ask(b"local", q))
                        if args.mode == "ask":
                            break
                except EOFError:
                    pass
                finally:
                    for worker in workers:
                        worker.cancel()
    finally:
        await ai.client.aclose()


def main():
    parser = argparse.ArgumentParser(prog="ripple")
    parser.add_argument(
        "mode", choices=["ask", "chat", "benchmark", "nearby", "serve", "tui"]
    )
    parser.add_argument("question", nargs="?", default="")
    parser.add_argument("--model")
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--config", type=Path)
    args = parser.parse_args()
    if args.mode == "ask" and not args.question.strip():
        parser.error("provide a question")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
