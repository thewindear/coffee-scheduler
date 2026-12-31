import json
import zlib
from typing import Any

# Valid RFC 8259 JSON never starts with 0x01, so a 1-byte magic prefix is unambiguous.
ZLIB_PREFIX = b"\x01"


def encode_redis_payload(
    payload: Any,
    *,
    enabled: bool = True,
    threshold_bytes: int = 512,
    level: int = 1,
) -> bytes:
    """Serialize payload to compact UTF-8 JSON bytes and optionally zlib-compress it."""
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if not enabled or len(raw) < threshold_bytes:
        return raw
    compressed = zlib.compress(raw, level)
    if 1 + len(compressed) >= len(raw):
        return raw
    return ZLIB_PREFIX + compressed


def decode_redis_payload(raw: bytes | str | None) -> Any:
    """Decode a Redis task payload stored as either zlib-prefixed bytes or plaintext JSON."""
    if raw is None:
        return {}
    if isinstance(raw, bytes):
        if raw.startswith(ZLIB_PREFIX):
            raw = zlib.decompress(raw[1:])
        return json.loads(raw.decode("utf-8"))
    return json.loads(raw)
