"""Minimal structured JSON logging; request bodies and secrets are never logged."""
import json
import logging
from datetime import UTC, datetime
from typing import Any


SAFE_EXTRA_FIELDS = (
    "request_id",
    "method",
    "path",
    "status_code",
    "duration_ms",
    "event",
    "symbol",
    "subscription_id",
    "failure_kind",
    "error_type",
    "provider_code",
    "retryable",
    "close_code",
    "close_reason",
    "sent_close_code",
    "sent_close_reason",
    "closure_mode",
    "retry_delay_seconds",
    "connection_duration_seconds",
    "stale_after_seconds",
    "duration_seconds",
    "elapsed_seconds",
    "accepted_ticks",
    "inserted_ticks",
    "last_tick_received_at",
    "last_tick_age_seconds",
    "stale_threshold_seconds",
    "reconnect_count",
    "feed_state",
    "watch_task_done",
    "persistence_healthy_at_start",
    "failure_reason",
    "result",
)


class JsonFormatter(logging.Formatter):
    """Serialize standard log records as one JSON object per line."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        for key in SAFE_EXTRA_FIELDS:
            value = getattr(record, key, None)
            if value is not None:
                payload[key] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, separators=(",", ":"), default=str)


def configure_logging(level: str) -> None:
    """Configure the root logger using a JSON formatter."""
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
