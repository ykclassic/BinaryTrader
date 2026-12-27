"""Regression tests for safe structured provider diagnostics."""

import json
import logging

from app.core.logging import JsonFormatter


def _record(message: str = "deriv_subscription_cleanup_failed") -> logging.LogRecord:
    return logging.LogRecord(
        name="app.brokers.deriv.adapter",
        level=logging.WARNING,
        pathname=__file__,
        lineno=1,
        msg=message,
        args=(),
        exc_info=None,
    )


def test_json_formatter_emits_allowlisted_cleanup_diagnostics() -> None:
    record = _record()
    record.symbol = "1HZ100V"
    record.subscription_id = "public-subscription-123"
    record.failure_kind = "provider_rejection"
    record.error_type = "BrokerAdapterError"
    record.provider_code = "InvalidSubscription"
    record.retryable = False

    payload = json.loads(JsonFormatter().format(record))

    assert payload["message"] == "deriv_subscription_cleanup_failed"
    assert payload["symbol"] == "1HZ100V"
    assert payload["subscription_id"] == "public-subscription-123"
    assert payload["failure_kind"] == "provider_rejection"
    assert payload["error_type"] == "BrokerAdapterError"
    assert payload["provider_code"] == "InvalidSubscription"
    assert payload["retryable"] is False


def test_json_formatter_omits_unapproved_extra_fields() -> None:
    record = _record()
    record.authorization = "must-not-be-logged"
    record.error_message = "unbounded provider text"
    record.database_url = "postgresql://user:secret@example.invalid/db"

    serialized = JsonFormatter().format(record)
    payload = json.loads(serialized)

    assert "authorization" not in payload
    assert "error_message" not in payload
    assert "database_url" not in payload
    assert "must-not-be-logged" not in serialized
    assert "postgresql://user:secret@example.invalid/db" not in serialized
