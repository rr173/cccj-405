"""Shared helpers for the store-local broadcast simulation.

The project uses only the Python standard library.  All identifiers and
hashes are deterministic enough for logs while still being unique per run.
"""

from __future__ import annotations

import hashlib
import json
import secrets
import time
from typing import Any


def now() -> float:
    return time.time()


def new_id(prefix: str) -> str:
    """Return a readable, collision-resistant identifier."""
    return f"{prefix}-{time.strftime('%Y%m%d')}-{secrets.token_hex(4).upper()}"


def audit_id() -> str:
    # Stable only after the final field report is accepted by the service.
    return f"AUD-{time.strftime('%Y%m%d')}-{secrets.token_hex(5).upper()}"


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def sha256_hex(data: bytes | str) -> str:
    if isinstance(data, str):
        data = data.encode("utf-8")
    return hashlib.sha256(data).hexdigest()


def hash_object(value: Any) -> str:
    return sha256_hex(canonical_json(value))


def hash_token(token: str) -> str:
    return sha256_hex(f"mall-capability:{token}")


def atomic_write_json(path: str | Any, value: dict[str, Any], mode: int = 0o600) -> None:
    """Write JSON atomically with restrictive permissions."""
    from pathlib import Path

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.tmp-{secrets.token_hex(3)}")
    tmp.write_bytes(canonical_json(value) + b"\n")
    tmp.chmod(mode)
    tmp.replace(path)
    try:
        path.chmod(mode)
    except OSError:
        pass


def read_json(path: str | Any) -> dict[str, Any]:
    from pathlib import Path

    return json.loads(Path(path).read_text(encoding="utf-8"))


class ApiError(Exception):
    def __init__(self, status: int, code: str, message: str, details: dict[str, Any] | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.details = details or {}

    def to_payload(self) -> dict[str, Any]:
        return {
            "ok": False,
            "error": {
                "code": self.code,
                "message": self.message,
                **self.details,
            },
        }
