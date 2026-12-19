"""Persistent stream identity, legacy checkpoint import, and health classification."""
from datetime import datetime, timezone

import db

BUILTIN_STREAM = "stream_cyber"
CONTINUE = "stream_continuation"
RESUME = "resume_from_checkpoint"
REPLAY = "replay_from_beginning"
FULL_RERUN = "full_rerun"


def checkpoint_key(pipeline):
    return f"stream:{pipeline}"


def upgrade_legacy_checkpoints(con):
    """Copy legacy checkpoints once, leaving the original rows available for inspection."""
    old = con.execute("SELECT * FROM stream_checkpoint").fetchall()
    checkpoints = {row["key"]: dict(row) for row in old}
    if "main" not in checkpoints:
        offset = con.execute("SELECT value FROM feed_state WHERE key='offset'").fetchone()
        if offset and str(offset[0]).isdigit():
            checkpoints["main"] = {"producer_offset": int(offset[0]),
                                   "consumer_offset": int(offset[0])}
    for legacy_key, values in checkpoints.items():
        name = BUILTIN_STREAM if legacy_key == "main" else legacy_key
        if legacy_key == "main":
            collision = con.execute(
                "SELECT 1 FROM runs r WHERE r.pipeline='main' AND "
                "(EXISTS (SELECT 1 FROM stream_events e WHERE e.run_id=r.id AND e.stream_key='main') "
                "OR EXISTS (SELECT 1 FROM record_errors e WHERE e.run_id=r.id)) LIMIT 1"
            ).fetchone()
            if collision:
                for blocked_name in (BUILTIN_STREAM, "main"):
                    con.execute("INSERT INTO stream_progress(key,migration_blocked,legacy_key) "
                                "VALUES (?,1,'main') ON CONFLICT(key) DO NOTHING",
                                (checkpoint_key(blocked_name),))
                continue
        producer = values["producer_offset"]
        consumer = values["consumer_offset"]
        processed = values.get("processed_count", 0)
        failed = values.get("failed_count", 0)
        if (any(type(value) is not int or not 0 <= value <= 2**63 - 1
                for value in (producer, consumer, processed, failed)) or consumer > producer):
            con.execute("INSERT INTO stream_progress(key,migration_blocked,legacy_key) "
                        "VALUES (?,1,?) ON CONFLICT(key) DO NOTHING",
                        (checkpoint_key(name), legacy_key))
            continue
        con.execute(
            "INSERT INTO stream_progress(key,producer_offset,consumer_offset,processed_count,"
            "failed_count,updated_at,source_signature,legacy_key) VALUES (?,?,?,?,?,?,?,?) "
            "ON CONFLICT(key) DO NOTHING",
            (checkpoint_key(name), producer, consumer, processed, failed,
             values.get("updated_at"), values.get("source_signature"),
             legacy_key if producer > consumer else None),
        )


def read_progress(con, key):
    row = con.execute("SELECT * FROM stream_progress WHERE key=?", (key,)).fetchone()
    if row is not None:
        return dict(row)
    return {"key": key, "generation": 1, "producer_offset": 0, "consumer_offset": 0,
            "processed_count": 0, "failed_count": 0, "updated_at": None,
            "source_signature": None, "legacy_key": None, "migration_blocked": 0}


def reset_for_replay(con, key):
    # The caller holds the pipeline admission lock and is creating a new run.
    con.execute(
        "INSERT INTO stream_progress_history(key,generation,producer_offset,consumer_offset,"
        "processed_count,failed_count,updated_at,source_signature,legacy_key,migration_blocked,archived_at) "
        "SELECT key,generation,producer_offset,consumer_offset,processed_count,failed_count,"
        "updated_at,source_signature,legacy_key,migration_blocked,? FROM stream_progress WHERE key=?",
        (db.utc_now(), key),
    )
    con.execute(
        "UPDATE stream_progress SET generation=generation+1,producer_offset=0,consumer_offset=0,"
        "processed_count=0,failed_count=0,updated_at=NULL,source_signature=NULL,legacy_key=NULL,"
        "migration_blocked=0 WHERE key=?", (key,),
    )
    return read_progress(con, key)


def require_usable(progress, signature=None):
    if progress["migration_blocked"]:
        raise ValueError("The legacy checkpoint has mixed ownership or invalid offsets. "
                         "Replay from beginning to start a new checkpoint.")
    if signature and progress["producer_offset"] and progress["source_signature"] not in (None, signature):
        raise ValueError("The replay source changed. Select a new stream or replay from beginning.")


def _utc(value):
    dt = datetime.fromisoformat(value)
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def stream_health(run, progress, interval, as_of=None):
    """Return display health, the current heartbeat, and the silence threshold."""
    threshold = max(15, interval * 3)
    if run is None:
        return ("needs_replay" if progress["migration_blocked"] else "idle"), None, threshold
    status = run["status"]
    if status != "running":
        return {"success": "completed", "failed": "unhealthy"}.get(status, status), None, threshold
    baseline = run.get("resumed_at") or run["started"]
    updated = progress["updated_at"]
    if not baseline:
        return "starting", None, threshold
    heartbeat = max(filter(None, (baseline, updated)), key=_utc)
    if ((as_of or datetime.now(timezone.utc)) - _utc(heartbeat)).total_seconds() > threshold:
        return "unhealthy", heartbeat, threshold
    return ("healthy" if updated and _utc(updated) >= _utc(baseline) else "starting"), heartbeat, threshold
