"""Deterministic identifiers, canonical JSON and integrity helpers."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import time
import uuid
from pathlib import Path
from typing import Any, Iterable


def new_id(prefix: str) -> str:
    """Return a durable-looking prefixed identifier."""
    return f"{prefix}_{uuid.uuid4().hex[:16]}"


def new_uuid() -> str:
    return str(uuid.uuid4())


def now_ts() -> float:
    return time.time()


def canonical_json(obj: Any) -> bytes:
    """Stable JSON encoding used for checksums and signatures."""
    return json.dumps(
        obj,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_text(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def sha256_json(obj: Any) -> str:
    return sha256_bytes(canonical_json(obj))


def random_key() -> bytes:
    """A fresh 32-byte HMAC key."""
    return secrets.token_bytes(32)


def load_or_create_key(path: str | Path) -> bytes:
    """Load a hex HMAC key from ``path`` or create one with mode 0600."""
    path = Path(path)
    if path.exists():
        raw = path.read_text(encoding="utf-8").strip()
        try:
            key = bytes.fromhex(raw)
        except ValueError:
            key = raw.encode("utf-8")
        if len(key) < 16:
            raise ValueError(f"signing key at {path} is too short")
        return key
    path.parent.mkdir(parents=True, exist_ok=True)
    key = random_key()
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}")
    tmp.write_text(key.hex(), encoding="utf-8")
    try:
        tmp.chmod(0o600)
    except OSError:
        pass
    os.replace(tmp, path)
    try:
        path.chmod(0o600)
    except OSError:
        pass
    return key


def sign_fields(key: bytes, fields: Iterable[Any]) -> str:
    """HMAC-SHA256 over the newline-joined canonical field values."""
    payload = "\n".join("" if f is None else str(f) for f in fields).encode("utf-8")
    return hmac.new(key, payload, hashlib.sha256).hexdigest()


def verify_signature(key: bytes, fields: Iterable[Any], signature: str) -> bool:
    if not signature:
        return False
    expected = sign_fields(key, fields)
    return hmac.compare_digest(expected, signature)


def atomic_write_json(path: str | Path, obj: Any, *, indent: int = 2) -> None:
    """Write JSON atomically (tmp file + replace) so readers never see half."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}-{uuid.uuid4().hex[:8]}")
    tmp.write_text(
        json.dumps(obj, indent=indent, ensure_ascii=False) + "\n",
        encoding="utf-8",
    )
    os.replace(tmp, path)
