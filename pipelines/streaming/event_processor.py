"""Shared event normalization and validation hook."""
import json
from quality import validate_record


def normalize_event(payload):
    if isinstance(payload, bytes):
        payload = payload.decode("utf-8")
    if isinstance(payload, str):
        payload = json.loads(payload)
    if not isinstance(payload, dict):
        raise ValueError("Streaming event must decode to an object")
    return payload


def validate_event(payload, quality=None):
    event = normalize_event(payload)
    validate_record(event, quality or {})
    return event
