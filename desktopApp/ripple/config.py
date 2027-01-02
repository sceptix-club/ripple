import json
import os
import re
from pathlib import Path
from urllib.parse import urlsplit
from uuid import UUID

from .wire import peer_id


def limits(config):
    for name, low, high, default in (
        ("workers", 1, 20, None),
        ("waiting", 1, 20, None),
        ("per_sender", 1, 2, None),
        ("outbox_limit", 2, 10000, 2048),
        ("per_minute", 1, 600, 12),
    ):
        value = config.get(name, default)
        if type(value) is not int or not low <= value <= high:
            raise ValueError(f"{name} must be an integer between {low} and {high}")


def validate(config, network=False):
    limits(config)
    if not config["model"].strip():
        raise ValueError("Missing Ollama model tag")
    for name, url in (("ollama", config["ollama"]), ("searxng", config["search"].get("searxng"))):
        if name == "searxng" and not url:
            continue
        parsed = urlsplit(url)
        if (
            parsed.scheme not in ("https", "http")
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
            or parsed.port == 0
        ):
            raise ValueError(f"Invalid {name} URL")
        if parsed.hostname not in ("localhost", "127.0.0.1", "::1") and (
            name == "ollama" or parsed.scheme != "https"
        ):
            raise ValueError(f"{name} requires loopback or HTTPS search")
    if not network:
        return
    local = peer_id(config["node_id"])
    names = set()
    if not config["trial_peers"]:
        raise ValueError("No provisioned trial peers")
    for peer, name in config["trial_peers"].items():
        if (
            peer_id(peer) == local
            or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name)
            or name.upper() in names
        ):
            raise ValueError("Invalid or duplicate trial peer configuration")
        names.add(name.upper())
    if config["transport"] == "nearby":
        if not Path(config["helper"]).is_file():
            raise ValueError("Nearby executable missing. Run nearby/build.ps1 first")
    elif config["transport"] == "ble":
        ids = {UUID(config["ble"][k]) for k in ("service", "write", "notify")}
        if len(ids) != 3:
            raise ValueError("Configure three distinct GATT UUIDs")
    else:
        raise ValueError("Unknown transport")


def provision(config, directory):
    """Transfer trial secrets from the installer to the service via an ACL-restricted file."""
    import win32crypt

    keys = trial_keys(config)
    if len(set(keys.values())) != len(keys):
        raise ValueError("Each peer needs a separate trial key")
    payload = json.dumps({peer.hex(): value.hex() for peer, value in keys.items()}).encode()
    # Machine scope allows the Local Service account to read an administrator's
    # provisioning file. Its containing directory must already have the service ACL.
    blob = win32crypt.CryptProtectData(
        payload, "Ripple trial", peer_id(config["node_id"]), None, None, 5
    )
    pending = directory / "peers.dpapi.new"
    pending.write_bytes(blob)
    pending.replace(directory / "peers.dpapi")


def trial_keys(config, directory=None):
    provisioned = {}
    if directory and os.name == "nt" and (directory / "peers.dpapi").exists():
        import win32crypt

        blob = (directory / "peers.dpapi").read_bytes()
        payload = win32crypt.CryptUnprotectData(blob, peer_id(config["node_id"]), None, None, 1)[1]
        provisioned = json.loads(payload)
    keys = {}
    for peer, name in config["trial_peers"].items():
        env = os.environ.pop(name, "")
        raw = provisioned.get(peer, "") if provisioned else env
        if not re.fullmatch("[0-9a-fA-F]{64}", raw):
            raise ValueError(f"Missing or invalid trial key in {name}")
        keys[peer_id(peer)] = bytes.fromhex(raw)
    return keys
