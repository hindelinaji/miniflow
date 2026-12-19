"""Incremental Batch watermarks."""
import json
from datetime import date, datetime, timezone

import db


def _normalized_watermark(value):
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, datetime.min.time())
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError("Incremental field must contain ISO dates or timestamps") from exc
    else:
        raise ValueError("Incremental field must contain ISO dates or timestamps")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc).isoformat(timespec="microseconds")


def identity_key(record, key_columns):
    if not key_columns:
        raise ValueError("Incremental processing requires identity columns")
    values = tuple(record.get(column) for column in key_columns)
    if any(value in (None, "") for value in values):
        raise ValueError("Incremental identity columns must have values")
    return json.dumps(values, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False)


class WatermarkTracker:
    def __init__(self, field, key_columns, state):
        self.field = field
        self.key_columns = tuple(key_columns)
        if not self.key_columns:
            raise ValueError("Incremental processing requires identity columns")
        previous = state.get("watermark")
        self.previous = (
            (_normalized_watermark(previous), state.get("last_key") or "")
            if previous is not None else None)
        self.latest = None

    def select(self, record):
        value = record.get(self.field)
        if value in (None, ""):
            return True, None
        marker = (_normalized_watermark(value), identity_key(record, self.key_columns))
        if self.previous is not None and marker <= self.previous:
            return False, marker
        if self.latest is None or marker > self.latest:
            self.latest = marker
        return True, marker


def get_watermark(dataset_id):
    row = db.fetch_one(
        "SELECT watermark,last_key FROM incremental_watermarks WHERE dataset_id=?",
        (dataset_id,))
    return dict(row) if row else {"watermark": None, "last_key": None}


def set_watermark(dataset_id, watermark=None, last_key=None):
    with db.transaction(immediate=True) as con:
        write_watermark(con, dataset_id, watermark, last_key)


def write_watermark(con, dataset_id, watermark, last_key):
    con.execute(
        "INSERT INTO incremental_watermarks(dataset_id,watermark,last_key,updated_at)"
        " VALUES (?,?,?,?) ON CONFLICT(dataset_id) DO UPDATE SET "
        "watermark=excluded.watermark,last_key=excluded.last_key,"
        "updated_at=excluded.updated_at",
        (dataset_id, watermark, last_key, db.utc_now()))
