import json
import zlib

import pytest
from pydantic import ValidationError

from app.core.config import Settings
from app.core.payload_codec import ZLIB_PREFIX, decode_redis_payload, encode_redis_payload


def _compact_json_bytes(payload: object) -> bytes:
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def test_settings_compression_defaults_and_bounds():
    settings = Settings(_env_file=None)
    assert settings.redis_payload_compression_enabled is True
    assert settings.redis_payload_compression_threshold_bytes == 512
    assert settings.redis_payload_compression_level == 1

    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_payload_compression_threshold_bytes=-1)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_payload_compression_level=0)
    with pytest.raises(ValidationError):
        Settings(_env_file=None, redis_payload_compression_level=10)


def test_encode_and_decode_large_compressible_json_with_unicode():
    payload = {
        "title": "咖啡调度任务测试",
        "items": [{"id": i, "note": "重复文本内容用于测试压缩率"} for i in range(40)],
    }
    raw_bytes = _compact_json_bytes(payload)
    encoded = encode_redis_payload(payload, enabled=True, threshold_bytes=512, level=1)

    assert len(raw_bytes) > 512
    assert encoded.startswith(ZLIB_PREFIX)
    assert len(encoded) < len(raw_bytes)
    assert decode_redis_payload(encoded) == payload


def test_threshold_boundary():
    payload = {"text": "a" * 500}
    raw_bytes = _compact_json_bytes(payload)
    threshold = len(raw_bytes)

    below = encode_redis_payload(payload, enabled=True, threshold_bytes=threshold + 1, level=1)
    assert not below.startswith(ZLIB_PREFIX)
    assert below == raw_bytes
    assert decode_redis_payload(below) == payload

    at_threshold = encode_redis_payload(payload, enabled=True, threshold_bytes=threshold, level=1)
    assert at_threshold.startswith(ZLIB_PREFIX)
    assert len(at_threshold) < len(raw_bytes)
    assert decode_redis_payload(at_threshold) == payload

    zero_threshold = encode_redis_payload(payload, enabled=True, threshold_bytes=0, level=1)
    assert zero_threshold.startswith(ZLIB_PREFIX)
    assert decode_redis_payload(zero_threshold) == payload


def test_compression_disabled_returns_plaintext():
    payload = {"data": "x" * 1024}
    raw_bytes = _compact_json_bytes(payload)
    encoded = encode_redis_payload(payload, enabled=False, threshold_bytes=0, level=1)

    assert not encoded.startswith(ZLIB_PREFIX)
    assert encoded == raw_bytes
    assert decode_redis_payload(encoded) == payload


def test_incompressible_data_falls_back_to_plaintext(monkeypatch):
    payload = {"k": "v"}
    raw_bytes = _compact_json_bytes(payload)
    assert 1 + len(zlib.compress(raw_bytes, 1)) >= len(raw_bytes)

    encoded = encode_redis_payload(payload, enabled=True, threshold_bytes=0, level=1)
    assert not encoded.startswith(ZLIB_PREFIX)
    assert encoded == raw_bytes
    assert decode_redis_payload(encoded) == payload

    large_payload = {"blob": "x" * 600}
    large_raw = _compact_json_bytes(large_payload)
    # Simulate a compressed stream whose size with the 1-byte prefix equals raw length.
    monkeypatch.setattr(zlib, "compress", lambda data, level: b"z" * (len(data) - 1))
    large_encoded = encode_redis_payload(large_payload, enabled=True, threshold_bytes=512, level=1)
    assert not large_encoded.startswith(ZLIB_PREFIX)
    assert large_encoded == large_raw
    assert decode_redis_payload(large_encoded) == large_payload


def test_decode_legacy_plaintext_and_none():
    payload = {"legacy": True, "name": "明文"}
    raw_str = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    raw_bytes = raw_str.encode("utf-8")

    assert decode_redis_payload(raw_bytes) == payload
    assert decode_redis_payload(raw_str) == payload
    assert decode_redis_payload(None) == {}


def test_decode_corrupted_data_raises():
    with pytest.raises(zlib.error):
        decode_redis_payload(ZLIB_PREFIX + b"corrupt-zlib-stream")

    with pytest.raises(json.JSONDecodeError):
        decode_redis_payload(ZLIB_PREFIX + zlib.compress(b"not-json"))

    with pytest.raises(json.JSONDecodeError):
        decode_redis_payload(b"{invalid-json")

    with pytest.raises(json.JSONDecodeError):
        decode_redis_payload("{invalid-json")
