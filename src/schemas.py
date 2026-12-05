"""The contract for an incoming record, checked before anything is scored.

The only hard requirement is a `session_id`: without one the record cannot be identified, reported or
matched to a label, so it goes to the dead-letter file. Every other field may be missing or odd; those
problems are handled softly by `features.find_issues` (the record is scored and marked degraded).
Fields the model does not use are not declared and are ignored.
"""
from __future__ import annotations

from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, StringConstraints, ValidationError

Scalar = str | int | float | None  # a list or an object where a single value belongs is a contract violation


class RawSession(BaseModel):
    model_config = ConfigDict(extra="ignore")

    session_id: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]
    account_id: Scalar = None
    event_ts: Scalar = None
    sensor_payload: str | dict[str, Any] | None = None
    granted_permissions: Scalar = None
    client_ua: Scalar = None
    handshake_ms: Scalar = None
    retry_count: Scalar = None
    sensor_consistency: Scalar = None
    session_duration_s: Scalar = None
    scan_duration_ms: Scalar = None
    visible_network_count: Scalar = None
    battery_level: Scalar = None
    ram_used_ratio: Scalar = None
    step_ratio: Scalar = None
    connection_type: Scalar = None
    os_family: Scalar = None
    app_build_channel: Scalar = None


def describe_errors(error: ValidationError) -> list[str]:
    """One short, readable reason per problem, e.g. 'session_id: Field required'."""
    by_field: dict[str, list[str]] = {}
    for e in error.errors():
        by_field.setdefault(str(e["loc"][0]) if e["loc"] else "", []).append(e["msg"])
    reasons = []
    for field, messages in by_field.items():
        if not field:
            reasons.append("message is not a JSON object")
        elif len(messages) > 1:  # a value that matched none of the allowed types: pydantic lists every type tried
            reasons.append(f"{field}: unsupported value type (expected text or a number)")
        else:
            reasons.append(f"{field}: {messages[0]}")
    return reasons
