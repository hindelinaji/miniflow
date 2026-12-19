"""Scheduler compatibility helpers."""
from datetime import datetime, timezone
from zoneinfo import ZoneInfo


def schedule_timezone(name=None):
    if not name or name == "local":
        name = "UTC"
    return ZoneInfo(name)


def utc_slot(now=None, timezone_name="UTC"):
    local = now or datetime.now(schedule_timezone(timezone_name))
    return local.strftime("%Y-%m-%d %H:%M")
