import json
import logging
import sys
import uuid
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

_HANDLER_ATTR = "_coffee_scheduler_log_handler"
_RESERVED_FIELDS = frozenset(
    {
        "authorization",
        "token",
        "digest",
        "secret",
        "password",
        "payload",
        "receipt",
        "summary",
        "artifacts",
        "extra",
    }
)


def sanitize_request_id(value: str | None) -> str:
    """Return a safe caller-supplied request ID or generate a new hex UUID."""
    if value is not None:
        cleaned = value.strip()
        if 1 <= len(cleaned) <= 128 and all(32 < ord(ch) < 127 for ch in cleaned):
            return cleaned
    return uuid.uuid4().hex


def _format_value(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    text = str(value)
    if not text or any(ch.isspace() or ch in ('"', "=") for ch in text):
        return json.dumps(text, ensure_ascii=False)
    return text


class StructuredFormatter(logging.Formatter):
    """Formats log records as key=value text lines or single-line JSON."""

    def __init__(self, fmt_mode: str = "text") -> None:
        super().__init__()
        self.fmt_mode = fmt_mode

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
        event = record.getMessage()
        req_id = getattr(record, "request_id", None) or request_id_var.get()
        raw_fields = getattr(record, "fields", None)
        fields = raw_fields if isinstance(raw_fields, dict) else {}

        if self.fmt_mode == "json":
            doc: dict[str, Any] = {
                "ts": ts,
                "level": record.levelname,
                "logger": record.name,
                "event": event,
            }
            if req_id:
                doc["request_id"] = req_id
            for key, val in fields.items():
                if key not in doc and val is not None:
                    doc[key] = val
            if record.exc_info:
                doc["exc_info"] = self.formatException(record.exc_info)
            return json.dumps(doc, ensure_ascii=False, default=str)

        parts = [ts, record.levelname, f"[{record.name}]", event]
        if req_id:
            parts.append(f"request_id={_format_value(req_id)}")
        for key, val in fields.items():
            if val is not None:
                parts.append(f"{key}={_format_value(val)}")
        line = " ".join(parts)
        if record.exc_info:
            line = f"{line}\n{self.formatException(record.exc_info)}"
        return line


def configure_logging(level: str = "INFO", fmt: str = "text") -> None:
    """Idempotently configure the root logger without removing external handlers (e.g. pytest caplog)."""
    numeric_level = getattr(logging, level.upper(), logging.INFO)
    fmt_mode = fmt.lower() if fmt.lower() in {"text", "json"} else "text"
    formatter = StructuredFormatter(fmt_mode=fmt_mode)

    root = logging.getLogger()
    root.setLevel(numeric_level)

    managed = next((h for h in root.handlers if getattr(h, _HANDLER_ATTR, False)), None)
    if managed is None:
        managed = logging.StreamHandler(sys.stdout)
        setattr(managed, _HANDLER_ATTR, True)
        root.addHandler(managed)
    managed.setLevel(numeric_level)
    managed.setFormatter(formatter)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    *,
    exc_info: Any = None,
    **fields: Any,
) -> None:
    """Emit a structured log event with non-None, non-sensitive metadata fields."""
    clean_fields = {
        k: v
        for k, v in fields.items()
        if v is not None and k.lower() not in _RESERVED_FIELDS
    }
    logger.log(
        level,
        event,
        extra={"fields": clean_fields, "request_id": request_id_var.get()},
        exc_info=exc_info,
    )
