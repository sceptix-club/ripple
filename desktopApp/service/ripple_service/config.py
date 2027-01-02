"""One set of defaults for the CLI, dashboard, helper and test harness."""

import tomllib
from pathlib import Path
from urllib.parse import urlsplit

from .wire import ID_BYTES, MAX_FRAME, MAX_LIFETIME

# Editable installs keep the existing service paths. Wheels bundle read-only
# defaults alongside the module and keep operator data outside site-packages.
PACKAGE = Path(__file__).resolve().parent
INSTALLED_WHEEL = (PACKAGE / "config.example.toml").is_file()
RESOURCES = PACKAGE if INSTALLED_WHEEL else PACKAGE.parent
ROOT = Path.home() / ".ripple" if INSTALLED_WHEEL else PACKAGE.parent
DEFAULTS = tomllib.loads((RESOURCES / "config.example.toml").read_text(encoding="utf8"))


def load_config(path=None, model=None):
    config = DEFAULTS.copy()
    if path is None and (ROOT / "config.toml").is_file():
        path = ROOT / "config.toml"
    if path is not None:
        config.update(tomllib.loads(path.read_text(encoding="utf8")))
    if model is not None:
        config["model"] = model
    for key, value in config.items():
        if key not in DEFAULTS or type(value) is not type(DEFAULTS[key]):
            raise ValueError(f"Invalid setting {key}")
        if type(value) is int and key != "keep_alive" and value < 1:
            raise ValueError(f"Expected positive {key}")
    if any(provider not in ("ddgs", "searxng") for provider in config["providers"]):
        raise ValueError("Invalid search provider")
    if not config["model"].strip():
        raise ValueError("Missing model")
    url = urlsplit(config["ollama_url"])
    if (
        url.scheme not in ("http", "https")
        or url.hostname not in ("127.0.0.1", "localhost", "::1")
        or url.username is not None
        or url.query
        or url.fragment
    ):
        raise ValueError("ollama_url must point to a local Ollama instance")
    _ = url.port
    config["ollama_url"] = config["ollama_url"].rstrip("/")
    if (
        config["num_ctx"]
        <= config["num_predict"]
        + config["prompt_reserve"]
        + len(config["instructions"].encode())
        + 128
    ):
        raise ValueError("num_ctx leaves too little room for questions")
    if (
        config["reply_bytes"] > DEFAULTS["reply_bytes"]
        or not MAX_LIFETIME <= config["retention_s"] <= DEFAULTS["retention_s"]
    ):
        raise ValueError("Reply size or retention outside mesh limits")
    if config["outbox_bytes"] < MAX_FRAME:
        raise ValueError("outbox_bytes must fit a complete frame")
    return config


def nearby_id(config):
    node = config["node_id"]
    if len(node) != ID_BYTES * 2 or any(
        c not in "0123456789abcdefABCDEF" for c in node
    ):
        raise ValueError(
            "Set node_id to the desktop's assigned 16-byte ID in hex before starting Nearby."
        )
    return node.lower()


def benchmark_questions(config):
    path = ROOT / config["benchmark_file"]
    if config["benchmark_file"] == DEFAULTS["benchmark_file"] and not path.exists():
        path = RESOURCES / config["benchmark_file"]
    text = path.read_text(encoding="utf8")
    questions = [line.strip() for line in text.splitlines() if line.strip()]
    if not questions:
        raise ValueError("Empty benchmark file")
    return questions
