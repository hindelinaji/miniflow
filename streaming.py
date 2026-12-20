"""Checkpointed CSV replay carried out by a task in the central Engine."""

import csv
import hashlib
from itertools import islice

import db
from pipelines import estimate_risk_score
from quality import record_error, validate_record
from stream_progress import checkpoint_key, read_progress, require_usable

FIELD_ALIASES = {
    "src_ip": ("Source IP Address", "source_ip", "src_ip", "source"),
    "dst_ip": ("Destination IP Address", "destination_ip", "dst_ip", "destination"),
    "attack_type": ("Attack Type", "attack_type", "event_type", "category"),
    "severity": ("Severity Level", "severity", "severity_level"),
    "anomaly": ("Anomaly Scores", "anomaly_score", "anomaly", "score"),
    "risk_score": ("Risk Score", "risk_score", "risk"),
    "source_status": ("Source Status", "source_status", "status", "event_status"),
}


def _normalized_name(value):
    return "".join(character for character in str(value).casefold()
                   if character.isalnum())


def _event_fields(row):
    columns = {_normalized_name(key): value for key, value in row.items()}
    values = {}
    for field, aliases in FIELD_ALIASES.items():
        values[field] = next(
            (columns[_normalized_name(alias)] for alias in aliases
             if _normalized_name(alias) in columns), None)
    return values


def _has_required_fields(headers):
    fields = _event_fields(dict.fromkeys(headers, ""))
    required = all(fields[name] is not None
                   for name in ("src_ip", "dst_ip", "attack_type", "severity"))
    return required and any(fields[name] is not None for name in ("anomaly", "risk_score"))


def replay_headers_compatible(headers):
    return _has_required_fields(headers)


def _normalize_severity(value):
    severity = str(value).strip()
    common = {"high": "High", "medium": "Medium", "moderate": "Medium",
              "low": "Low", "critical": "Critical", "info": "Info",
              "informational": "Informational"}
    return common.get(severity.casefold(), severity)


def validate_replay_source(path):
    with path.open(newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not replay_headers_compatible(reader.fieldnames or ()):
            raise ValueError("The replay CSV is missing required columns")
        if next(reader, None) is None:
            raise ValueError("The replay CSV has no records")


def replay_source_signature(path):
    stat = path.stat()
    source_id = f"{path.resolve()}\n{stat.st_size}\n{stat.st_mtime_ns}"
    return hashlib.sha256(source_id.encode()).hexdigest()


def _checkpoint(key, signature):
    with db.transaction(immediate=True) as con:
        db.lock_key(con, f"miniflow:checkpoint:{key}")
        con.execute("INSERT INTO stream_progress(key) VALUES (?) ON CONFLICT(key) DO NOTHING",
                    (key,))
        state = read_progress(con, key)
        require_usable(state, signature)
        con.execute("UPDATE stream_progress SET source_signature=? WHERE key=?", (signature, key))
        return state


def _batch_records(handle, offset):
    reader = csv.DictReader(handle)
    if not _has_required_fields(reader.fieldnames or ()):
        raise ValueError("The replay CSV is missing required columns")
    if offset:
        count = sum(1 for _ in reader)
        if not count:
            raise ValueError("The replay CSV has no records")
        handle.seek(0)
        reader = csv.DictReader(handle)
        for _ in range(offset % count):
            next(reader)
    while True:
        yielded = False
        for row in reader:
            yielded = True
            yield row
        handle.seek(0)
        reader = csv.DictReader(handle)
        if not yielded:
            try:
                yield next(reader)
            except StopIteration as exc:
                raise ValueError("The replay CSV has no records") from exc


def event_values(row):
    if None in row:
        raise ValueError("CSV row contains excess fields")
    fields = _event_fields(row)
    required = ("src_ip", "dst_ip", "attack_type", "severity")
    if any(fields[name] in (None, "") for name in required):
        raise ValueError("CSV row is missing a required alert field")
    severity = _normalize_severity(fields["severity"])
    risk_score = fields["risk_score"]
    if risk_score not in (None, ""):
        if isinstance(risk_score, bool):
            raise ValueError("Risk score must be numeric")
        try:
            risk_score = float(risk_score)
        except (TypeError, ValueError) as exc:
            raise ValueError("Risk score must be numeric") from exc
        validate_record({"risk_score": risk_score},
                        {"types": {"risk_score": "number"}})
    else:
        risk_score = None
    anomaly = fields["anomaly"]
    if anomaly in (None, ""):
        if risk_score is None:
            raise ValueError("CSV row needs an anomaly or risk score")
        score = 0.0
    else:
        try:
            score = float(anomaly)
        except (TypeError, ValueError) as exc:
            raise ValueError("Anomaly score must be numeric") from exc
        validate_record({"score": score}, {"types": {"score": "number"}})
    if risk_score is None:
        risk_score = estimate_risk_score(severity, score)
    source_status = fields["source_status"]
    return {
        "src_ip": str(fields["src_ip"]).strip(),
        "dst_ip": str(fields["dst_ip"]).strip(),
        "attack_type": str(fields["attack_type"]).strip(),
        "severity": severity,
        "anomaly": score,
        "risk_score": risk_score,
        "source_status": (str(source_status).strip()
                          if source_status not in (None, "") else None),
    }


def _alert(con, event_id, ts, values):
    inserted = con.execute(
        "INSERT INTO alerts(event_id,ts,src_ip,dst_ip,attack_type,severity,anomaly,"
        "risk_score,source_status,status,source) "
        "VALUES (?,?,?,?,?,?,?,?,?,'new','simulated_stream') "
        "ON CONFLICT DO NOTHING RETURNING id",
        (event_id, ts, values["src_ip"], values["dst_ip"], values["attack_type"],
         values["severity"], values["anomaly"], values["risk_score"],
         values["source_status"])).fetchone()
    if inserted:
        con.execute("INSERT INTO alert_history(alert_id,ts,src_ip,dst_ip,attack_type,"
                    "severity,anomaly) VALUES (?,?,?,?,?,?,?)",
                    (inserted[0], ts, values["src_ip"], values["dst_ip"],
                     values["attack_type"], values["severity"], values["anomaly"]))


def _flush_legacy_pending(key, offsets, all_alerts):
    if not offsets["legacy_key"]:
        return
    with db.transaction(immediate=True) as con:
        events = con.execute(
            "SELECT * FROM stream_events WHERE stream_key=? AND id>? AND id<=? "
            "AND status='pending' ORDER BY id",
            (offsets["legacy_key"], offsets["consumer_offset"], offsets["producer_offset"])).fetchall()
        for event in events:
            if all_alerts or event["severity"] == "High":
                values = {
                    name: event[name] for name in
                    ("src_ip", "dst_ip", "attack_type", "severity", "anomaly",
                     "risk_score", "source_status")
                }
                _alert(con, event["id"], event["ts"], values)
            con.execute("UPDATE stream_events SET status='processed' WHERE id=?", (event["id"],))
        con.execute("UPDATE stream_progress SET consumer_offset=producer_offset, "
                    "processed_count=processed_count+?,updated_at=?,legacy_key=NULL WHERE key=?",
                    (len(events), db.utc_now(), key))


def _store_batch(ctx, key, offset, rows, all_alerts):
    failed = 0
    with db.transaction(immediate=True) as con:
        db.lock_key(con, "miniflow:stream-events")
        next_id = con.execute("SELECT COALESCE(MAX(id),0)+1 FROM stream_events").fetchone()[0]
        ts = db.utc_now()
        for number, row in enumerate(rows, offset + 1):
            try:
                validate_record(row, ctx["params"].get("quality", {}))
                values = event_values(row)
            except (ValueError, TypeError, OverflowError) as exc:
                failed += 1
                record_error(con, ctx, number, exc, {str(k): v for k, v in row.items()})
                continue
            con.execute("INSERT INTO stream_events(id,ts,src_ip,dst_ip,attack_type,severity,"
                        "anomaly,risk_score,source_status,status,stream_key,source_offset,run_id) "
                        "VALUES (?,?,?,?,?,?,?,?,?,'processed',?,?,?)",
                        (next_id, ts, values["src_ip"], values["dst_ip"],
                         values["attack_type"], values["severity"], values["anomaly"],
                         values["risk_score"], values["source_status"], key, number,
                         ctx["run_id"]))
            if all_alerts or values["severity"] == "High":
                _alert(con, next_id, ts, values)
            next_id += 1
        current = offset + len(rows)
        con.execute("UPDATE stream_progress SET producer_offset=?,consumer_offset=?,"
                    "processed_count=processed_count+?,failed_count=failed_count+?,updated_at=? "
                    "WHERE key=?", (current, current, len(rows) - failed, failed, ts, key))
    return failed


def run_replay(ctx, path):
    params = ctx["params"]
    stop = ctx["cancel"]
    key = checkpoint_key(ctx["pipeline"])
    limit = params["limit"]
    all_alerts = params["alert_mode"] == "all"
    interval = params["interval"]
    batch_size = params["batch_size"]
    checkpoint = _checkpoint(key, replay_source_signature(path))
    _flush_legacy_pending(key, checkpoint, all_alerts)
    offset = checkpoint["producer_offset"]
    processed = failed = 0
    with path.open(newline="", encoding="utf-8-sig") as handle:
        records = _batch_records(handle, offset)
        while not stop.is_set() and (not limit or processed < limit):
            status = db.fetch_one("SELECT status FROM runs WHERE id=?", (ctx["run_id"],))
            if not status or status["status"] == "stopping":
                break
            if status["status"] == "paused":
                stop.wait(0.2)
                continue
            size = min(batch_size, limit - processed) if limit else batch_size
            batch = list(islice(records, size))
            failed += _store_batch(ctx, key, offset + processed, batch, all_alerts)
            processed += len(batch)
            if not limit or processed < limit:
                stop.wait(interval)
    return {"processed": processed, "successful": processed - failed, "failed": failed,
            "offset": offset + processed}
