"""
SOAR mini playbooks and the original MiniFlow pipeline definitions.
Task functions run in separate processes through the shared Engine.
"""
import csv
import json
import math
import os
import random
import sqlite3
import time
from contextlib import ExitStack, closing
from dataclasses import dataclass
from pathlib import Path

import db as database

DATASET_NAME = "cybersecurity_attacks.csv"
DEFAULT_BASE = Path(os.environ.get("PROJECT_DIR", Path.home() / "projet_cyber"))


def resolve_dataset_path():
    configured = os.environ.get("DATASET_PATH")
    if configured:
        path = Path(configured).expanduser()
        return path / DATASET_NAME if path.is_dir() else path

    base = Path(os.environ.get("PROJECT_DIR", DEFAULT_BASE)).expanduser()
    candidates = [
        base / "data" / DATASET_NAME,
        base / "data" / "raw" / DATASET_NAME,
        base / DATASET_NAME,
    ]
    if not os.environ.get("PROJECT_DIR"):
        app_dir = Path(__file__).parent
        downloads_dir = Path.home() / "Downloads" / "tp jamal" / "CyberSecurity"
        candidates.extend((
            app_dir / "data" / DATASET_NAME,
            app_dir / DATASET_NAME,
            downloads_dir / DATASET_NAME,
            downloads_dir / "data" / DATASET_NAME,
            app_dir / "data" / "raw" / DATASET_NAME,
        ))
    return next((path for path in candidates if path.is_file()), candidates[0])


CSV = resolve_dataset_path()
if os.environ.get("PROJECT_DIR"):
    BASE = Path(os.environ["PROJECT_DIR"]).expanduser()
elif CSV.is_file():
    if CSV.parent.name.lower() == "raw" and CSV.parent.parent.name.lower() == "data":
        BASE = CSV.parents[2]
    else:
        BASE = CSV.parent.parent if CSV.parent.name.lower() == "data" else CSV.parent
else:
    BASE = DEFAULT_BASE
WORK = BASE / "data" / "miniflow"
BLACKLIST = Path(__file__).parent / "ip_blacklist.txt"


def run_file(ctx, filename):
    directory = WORK / "runs" / database.work_namespace() / str(int(ctx["run_id"]))
    directory.mkdir(parents=True, exist_ok=True)
    return directory / filename


@dataclass
class Task:
    name: str
    fn: object
    retries: int = 0
    retry_delay: float = 3
    timeout: float = None
    always: bool = False
    depends_on: list = None
    trigger_rule: str = "all_success"
    pool: str = "default"
    priority: int = 10


@dataclass
class Pipeline:
    name: str
    description: str
    tasks: list
    every_s: int = 120
    kind: str = "batch"
    timeout: float = None
    max_parallel_tasks: int = 2
    max_active_runs: int = 1
    catchup: bool = False
    schedule_cron: str = None
    params: dict = None
    pool_limits: dict = None
    concurrency_group: str = None


def db():
    return database.connection()


def record_lineage(ctx, source, target, operation):
    with database.transaction() as con:
        con.execute(
            "INSERT INTO lineage(run_id,task,source,target,operation,ts) "
            "VALUES (?,?,?,?,?,?)",
            (ctx["run_id"], ctx["task"], str(source), str(target), operation,
             database.utc_now()))


# ---------------------------------------------------------------- original batch
def wh():
    con = database.connection("warehouse")
    if not database.is_postgres("warehouse"):
        con.execute("""CREATE TABLE IF NOT EXISTS daily_attacks (
            day TEXT, attack_type TEXT, nb INTEGER, PRIMARY KEY (day, attack_type))""")
        con.execute("""CREATE TABLE IF NOT EXISTS clean_attacks (
            ts TEXT, src_ip TEXT, dst_ip TEXT, protocol TEXT, attack_type TEXT,
            severity TEXT, anomaly REAL, hour INTEGER, is_high_severity INTEGER,
            PRIMARY KEY (ts, src_ip, dst_ip))""")
        con.commit()
    return con


def counts():
    import pandas as pd

    df = pd.read_csv(CSV, usecols=["Timestamp", "Attack Type"], parse_dates=["Timestamp"])
    df["day"] = df["Timestamp"].dt.strftime("%Y-%m-%d")
    return df.groupby(["day", "Attack Type"]).size()


def compute(days, attack_type=None):
    return {(d, t): int(n) for (d, t), n in counts().items()
            if d in days and (not attack_type or t == attack_type)}


def upsert_days(con, rows):
    con.executemany("""INSERT INTO daily_attacks VALUES (?,?,?)
        ON CONFLICT(day,attack_type) DO UPDATE SET nb=excluded.nb""",
                    [(d, t, n) for (d, t), n in rows.items()])
    con.commit()


def reprocess_days(con, days):
    days = sorted(set(days))
    if not days:
        return 0
    marks = ",".join("?" * len(days))
    rows = compute(set(days))
    with con:
        con.execute(f"DELETE FROM daily_attacks WHERE day IN ({marks})", days)
        con.executemany("INSERT INTO daily_attacks VALUES (?,?,?)",
                        [(d, t, n) for (d, t), n in rows.items()])
    return len(rows)


COLS = ["Timestamp", "Source IP Address", "Destination IP Address", "Protocol",
        "Attack Type", "Severity Level", "Anomaly Scores"]
CONTRACT = {"ts": "str", "src_ip": "str", "dst_ip": "str", "protocol": "str",
            "attack_type": "str", "severity": "str", "anomaly": "float",
            "hour": "int", "is_high_severity": "int"}


ATTACK_COLUMNS = tuple(CONTRACT)[:7]
SHAPE_ERROR = "_source_shape_error"
BATCH_SIZE = 5000
CSV_DATASET_PARAM = {"type": "str", "formats": ["csv"]}
ATTACK_PARAMS = {
    "dataset_id": {**CSV_DATASET_PARAM, "required_columns": COLS},
    "quality": {"type": "object", "default": {}},
    "error_policy": {"type": "str", "default": "fail", "allowed": ["fail", "continue"]},
}


def attack_csv_path(params):
    if params.get("dataset_id"):
        from generic_data import csv_dataset_path
        return csv_dataset_path(params["dataset_id"])
    return CSV


def etl_extract(ctx):
    raw = run_file(ctx, "raw.csv")
    count = 0
    source_path = attack_csv_path(ctx.get("params", {}))
    with source_path.open(newline="", encoding="utf-8-sig") as source, raw.open(
            "w", newline="", encoding="utf-8") as target:
        reader = csv.reader(source, strict=True)
        writer = csv.writer(target)
        header = next(reader, [])
        missing = set(COLS) - set(header)
        if missing:
            raise ValueError("Source CSV is missing columns: " + ", ".join(sorted(missing)))
        if any(header.count(column) != 1 for column in COLS):
            raise ValueError("Required source columns must be unique")
        positions = [header.index(column) for column in COLS]
        writer.writerow([*COLS, SHAPE_ERROR])
        for cells in reader:
            if not cells:
                continue
            count += 1
            error = ""
            if len(cells) != len(header):
                error = f"Expected {len(header)} columns, found {len(cells)}"
            writer.writerow([*(cells[i] if i < len(cells) else "" for i in positions), error])
    record_lineage(ctx, source_path, raw, "extract")
    ctx["log"](f"EXTRACT: {count} rows from {source_path.name}")
    return {"extracted": count}


def _normalize_attack(payload, warehouse):
    import pandas as pd

    for column in COLS[:3]:
        if not payload[column].strip():
            raise ValueError(f"Required field is missing: {column}")
    try:
        timestamp = pd.Timestamp(payload["Timestamp"])
        if pd.isna(timestamp):
            raise ValueError
    except (ValueError, OverflowError) as exc:
        raise ValueError("Timestamp is invalid") from exc
    if timestamp.tzinfo is not None:
        timestamp = timestamp.tz_convert("UTC").tz_localize(None)
    anomaly = None
    if payload["Anomaly Scores"].strip():
        try:
            anomaly = float(payload["Anomaly Scores"])
            if not math.isfinite(anomaly):
                raise ValueError
        except (ValueError, OverflowError) as exc:
            raise ValueError("Anomaly Scores must be a finite number") from exc
    record = {
        "ts": timestamp.isoformat(sep=" ", timespec="seconds" if warehouse else "auto"),
        "src_ip": payload["Source IP Address"],
        "dst_ip": payload["Destination IP Address"],
        "protocol": payload["Protocol"] or None,
        "attack_type": payload["Attack Type"] or None,
        "severity": payload["Severity Level"] or None,
        "anomaly": anomaly,
        "hour": timestamp.hour,
        "is_high_severity": int(payload["Severity Level"] == "High"),
    }
    return record


def _persist_attack_rejections(ctx, rejects, counts=None, fail_fast=False):
    from quality import record_error

    with database.transaction() as con:
        for row_number, error, payload in rejects:
            record_error(con, ctx, row_number, error, payload)
        if counts is not None:
            failed = counts["failed"]
            status = "failed" if failed and fail_fast else "warning" if failed else "success"
            con.execute("INSERT INTO data_quality(ts,run_id,task,check_name,status,metric,threshold,"
                        "details) VALUES (?,?,?,?,?,?,?,?)",
                        (database.utc_now(), ctx["run_id"], ctx["task"], "rejected_records",
                         status, failed, 0, json.dumps(counts)))


def _stage_attacks(ctx, target, *, warehouse):
    from quality import validate_record

    raw = run_file(ctx, "raw.csv")
    params = ctx.get("params", {})
    spec = params.get("quality", {})
    fail_fast = params.get("error_policy", "fail") == "fail"
    counts = {"processed": 0, "successful": 0, "failed": 0, "skipped": 0}
    rejects = []
    columns = tuple(CONTRACT) if warehouse else ATTACK_COLUMNS
    with ExitStack() as stack:
        source = stack.enter_context(raw.open(newline="", encoding="utf-8"))
        output = stack.enter_context(target.open("w", newline="", encoding="utf-8"))
        seen = None
        if warehouse:
            seen = stack.enter_context(closing(sqlite3.connect(run_file(ctx, "etl_identity.db"))))
            seen.execute("CREATE TABLE IF NOT EXISTS seen(ts TEXT,src TEXT,dst TEXT,PRIMARY KEY(ts,src,dst))")
            seen.execute("DELETE FROM seen")
        writer = csv.writer(output)
        writer.writerow(columns)
        for number, row in enumerate(csv.DictReader(source), start=1):
            counts["processed"] += 1
            shape_error = row.pop(SHAPE_ERROR, "")
            try:
                if shape_error:
                    raise ValueError(shape_error)
                record = _normalize_attack(row, warehouse)
                protocol = record["protocol"]
                transformed = {**record, "protocol": protocol.upper() if protocol else None}
                validate_record(transformed, spec)
            except ValueError as exc:
                counts["failed"] += 1
                rejects.append((number, str(exc), row))
                if fail_fast:
                    _persist_attack_rejections(ctx, rejects, counts, fail_fast=True)
                    raise ValueError(f"Source row {number}: {exc}") from exc
                if len(rejects) == BATCH_SIZE:
                    _persist_attack_rejections(ctx, rejects)
                    rejects.clear()
                continue
            if warehouse:
                if record["anomaly"] is None:
                    counts["skipped"] += 1
                    continue
                inserted = seen.execute("INSERT OR IGNORE INTO seen VALUES (?,?,?)",
                                        (record["ts"], record["src_ip"], record["dst_ip"]))
                if not inserted.rowcount:
                    counts["skipped"] += 1
                    continue
                record = transformed
            writer.writerow([record[key] for key in columns])
            counts["successful"] += 1
        if warehouse:
            seen.commit()
    _persist_attack_rejections(ctx, rejects, counts)
    ctx["log"]("Rows examined={processed}, accepted={successful}, rejected={failed}, "
               "skipped={skipped}".format(**counts))
    return counts


def _attack_batches(path, columns):
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle, strict=True)
        if reader.fieldnames != list(columns):
            raise ValueError("Staged attack data has an unexpected header")
        batch = []
        for row in reader:
            if None in row or any(value is None for value in row.values()):
                raise ValueError("Staged attack row has an unexpected number of fields")
            row["anomaly"] = float(row["anomaly"]) if row["anomaly"] else None
            if "hour" in row:
                row["hour"] = int(row["hour"])
                row["is_high_severity"] = int(row["is_high_severity"])
            batch.append(tuple(row[column] if row[column] != "" else None for column in columns))
            if len(batch) == BATCH_SIZE:
                yield batch
                batch = []
        if batch:
            yield batch


def etl_transform(ctx):
    clean = run_file(ctx, "clean.csv")
    counts = _stage_attacks(ctx, clean, warehouse=True)
    record_lineage(ctx, run_file(ctx, "raw.csv"), clean, "transform")
    return {**counts, "transformed": counts["successful"],
            "discarded": counts["failed"] + counts["skipped"]}


def etl_validate(ctx):
    count = 0
    for batch in _attack_batches(run_file(ctx, "clean.csv"), tuple(CONTRACT)):
        for ts, src, dst, _, _, _, anomaly, hour, high in batch:
            if (not ts or not src or not dst or anomaly is None or not math.isfinite(anomaly)
                    or not 0 <= hour <= 23 or high not in (0, 1)):
                raise ValueError("Staged ETL row violates the warehouse contract")
        count += len(batch)
    ctx["log"](f"VALIDATE: contract OK ({count} rows)")


def etl_load(ctx):
    clean = run_file(ctx, "clean.csv")
    statement = """INSERT INTO clean_attacks VALUES (?,?,?,?,?,?,?,?,?)
        ON CONFLICT(ts,src_ip,dst_ip) DO UPDATE SET
        protocol=excluded.protocol,attack_type=excluded.attack_type,
        severity=excluded.severity,anomaly=excluded.anomaly,
        hour=excluded.hour,is_high_severity=excluded.is_high_severity"""
    loaded = 0
    with wh() as con:
        for rows in _attack_batches(clean, tuple(CONTRACT)):
            con.executemany(statement, rows)
            loaded += len(rows)
        count = con.execute("SELECT COUNT(*) FROM clean_attacks").fetchone()[0]
    record_lineage(ctx, clean, "warehouse.clean_attacks", "load")
    ctx["log"](f"LOAD: {count} rows in clean_attacks")
    return {"processed": loaded, "successful": loaded, "failed": 0, "stored": count}


def elt_load_raw(ctx):
    source = run_file(ctx, "raw.csv")
    validated = run_file(ctx, "validated_raw.csv")
    counts = _stage_attacks(ctx, validated, warehouse=False)
    with database.transaction() as con:
        for rows in _attack_batches(validated, ATTACK_COLUMNS):
            con.executemany(
                "INSERT INTO raw_attacks VALUES (?,?,?,?,?,?,?) "
                "ON CONFLICT(ts,src_ip,dst_ip) DO UPDATE SET protocol=excluded.protocol,"
                "attack_type=excluded.attack_type,severity=excluded.severity,anomaly=excluded.anomaly",
                rows)
    record_lineage(ctx, source, validated, "validate_raw")
    record_lineage(ctx, validated, "raw_attacks", "load_raw")
    return counts


def elt_transform_sql(ctx):
    con = db()
    con.execute("DELETE FROM clean_attacks_elt")
    con.execute("""INSERT INTO clean_attacks_elt
        (ts,src_ip,dst_ip,protocol,attack_type,severity,anomaly,hour,
         is_high_severity)
        SELECT ts,src_ip,dst_ip,UPPER(protocol),attack_type,severity,
               anomaly,CAST(substr(CAST(ts AS TEXT),12,2) AS INTEGER),
               CASE WHEN severity='High' THEN 1 ELSE 0 END
        FROM raw_attacks""")
    count = con.execute("SELECT COUNT(*) FROM clean_attacks_elt").fetchone()[0]
    con.commit()
    con.close()
    record_lineage(ctx, "raw_attacks", "clean_attacks_elt", "transform_sql")
    ctx["log"](f"ELT TRANSFORM SQL: rebuilt {count} clean rows")


def quality_nulls(ctx):
    import pandas as pd

    df = pd.read_csv(attack_csv_path(ctx.get("params", {})), usecols=["Timestamp", "Source IP Address",
                                   "Attack Type", "Severity Level",
                                   "Anomaly Scores"])
    null_rate = float(df.isna().mean().mean())
    con = db()
    con.execute("""INSERT INTO data_quality(ts,run_id,task,check_name,status,
        metric,threshold,details) VALUES (?,?,?,?,?,?,?,?)""",
        (database.utc_now(), ctx["run_id"],
         ctx["task"], "null_rate", "success" if null_rate <= 0.05 else "failed",
         null_rate, 0.05, f"null rate across sampled columns={null_rate:.4%}"))
    con.commit()
    con.close()
    ctx["log"](f"DATA QUALITY: null rate {null_rate:.4%} threshold 5%")
    if null_rate > 0.05:
        raise ValueError("Null-rate contract check failed")


def quality_duplicates(ctx):
    import pandas as pd

    df = pd.read_csv(attack_csv_path(ctx.get("params", {})), usecols=["Timestamp", "Source IP Address",
                                   "Destination IP Address"])
    duplicates = int(df.duplicated(
        subset=["Timestamp", "Source IP Address", "Destination IP Address"]).sum())
    con = db()
    con.execute("""INSERT INTO data_quality(ts,run_id,task,check_name,status,
        metric,threshold,details) VALUES (?,?,?,?,?,?,?,?)""",
        (database.utc_now(), ctx["run_id"],
         ctx["task"], "duplicates", "success" if duplicates == 0 else "warning",
         duplicates, 0, f"duplicate rows={duplicates}"))
    con.commit()
    con.close()
    ctx["log"](f"DATA QUALITY: duplicate keys={duplicates}")


def flaky_extract(ctx):
    if ctx["attempt"] == 1:
        ctx["log"]("SIMULATED failure: first attempt", "ERROR")
        raise ConnectionError("Simulated connection failure")
    ctx["log"](f"Recovered on attempt {ctx['attempt']}")


def process_day(ctx):
    day = ctx["params"].get("day", "2023-10-05")
    rows = compute({day})
    upsert_days(wh(), rows)
    ctx["log"](f"Processed {day}: {sum(rows.values())} attacks")


def slow_task(ctx):
    ctx["log"]("Timeout demo: task sleeps 20 seconds")
    time.sleep(20)


def report(ctx):
    ctx["log"]("Final report (always task)")


def backfill_incremental(ctx):
    batch = int(ctx["params"].get("batch_size", 3))
    con = wh()
    last = con.execute("SELECT MAX(day) FROM daily_attacks").fetchone()[0] or "0000-00-00"
    days = sorted({d for d, _ in counts().index})
    todo = [d for d in days if d > last][:batch]
    if not todo:
        ctx["log"]("Nothing to backfill")
        return
    upsert_days(con, compute(set(todo)))
    ctx["log"](f"Backfill complete: {todo}")


def backfill_selective(ctx):
    days = ctx["params"].get("days", [])
    attack_type = ctx["params"].get("attack_type")
    if isinstance(days, str):
        days = [d.strip() for d in days.split(",") if d.strip()]
    con = wh()
    rows = compute(set(days), attack_type)
    upsert_days(con, rows)
    ctx["log"](f"SELECTIVE BACKFILL: days={days}, attack_type={attack_type or 'all'}, rows={len(rows)}")


def backfill_range(ctx):
    import pandas as pd

    start = ctx["params"].get("start")
    end = ctx["params"].get("end")
    chunk_size = int(ctx["params"].get("chunk_size", 3))
    if not start or not end:
        raise ValueError("start and end parameters are required")
    start_date = pd.Timestamp(start)
    end_date = pd.Timestamp(end)
    span = (end_date - start_date).days
    if not 0 <= span <= 36600:
        raise ValueError("Backfill needs an ordered date range spanning at most 36600 days")
    days = [(start_date + pd.Timedelta(days=i)).strftime("%Y-%m-%d")
            for i in range(span + 1)]
    con = wh()
    total = 0
    for i in range(0, len(days), chunk_size):
        chunk = days[i:i+chunk_size]
        rows = compute(set(chunk))
        upsert_days(con, rows)
        total += len(rows)
    ctx["log"](f"RANGE BACKFILL: {start} to {end}, chunk={chunk_size}, rows={total}")


def inject_errors(ctx):
    con = wh()
    if con.execute("SELECT COUNT(*) FROM daily_attacks").fetchone()[0] == 0:
        upsert_days(con, compute({"2023-10-01", "2023-10-02", "2023-10-03"}))
    first = con.execute("SELECT day,attack_type FROM daily_attacks "
                        "ORDER BY day,attack_type LIMIT 1").fetchone()
    last = con.execute("SELECT day,attack_type FROM daily_attacks "
                       "ORDER BY day DESC,attack_type DESC LIMIT 1").fetchone()
    if first:
        con.execute("UPDATE daily_attacks SET nb=999 WHERE day=? AND attack_type=?",
                    (first[0], first[1]))
    if last:
        con.execute("UPDATE daily_attacks SET nb=0 WHERE day=? AND attack_type=?",
                    (last[0], last[1]))
    con.commit()
    ctx["log"]("Injected two errors", "WARNING")


def detect_errors(ctx):
    con = wh()
    loaded = {(d, t): n for d, t, n in con.execute(
        "SELECT day,attack_type,nb FROM daily_attacks")}
    expected = compute({d for d, _ in loaded})
    bad = sorted({d for d, t in set(loaded) | set(expected)
                  if loaded.get((d, t)) != expected.get((d, t))})
    run_file(ctx, "bad_days.json").write_text(json.dumps(bad), encoding="utf-8")
    ctx["log"](f"Incorrect days: {bad}")


def fix_errors(ctx):
    bad = json.loads(run_file(ctx, "bad_days.json").read_text(encoding="utf-8"))
    if not bad:
        ctx["log"]("No errors")
        return
    n = reprocess_days(wh(), bad)
    ctx["log"](f"Reprocessed {n} rows")


def reprocess_selective(ctx):
    days = ctx["params"].get("days", [])
    if isinstance(days, str):
        days = [d.strip() for d in days.split(",") if d.strip()]
    con = wh()
    n = reprocess_days(con, days)
    ctx["log"](f"SELECTIVE REPROCESS: BEFORE=selected {days}, AFTER={n} recomputed rows")


def long_job(ctx):
    for i in range(1, 61):
        time.sleep(1)
        if i % 5 == 0:
            ctx["log"](f"Working... {i}/60")


# -------------------------------------------------------------- SOAR helpers
def alert_data(alert_id):
    con = db()
    row = con.execute("SELECT * FROM alerts WHERE id=?", (alert_id,)).fetchone()
    con.close()
    if not row:
        raise KeyError(alert_id)
    return dict(row)


def update_alert(alert_id, **fields):
    con = db()
    assignments = ",".join(f"{key}=?" for key in fields)
    con.execute(f"UPDATE alerts SET {assignments} WHERE id=?",
                [*fields.values(), alert_id])
    con.commit()
    con.close()


def soar_detect(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    ctx["log"](f"DETECT: alert #{alert['id']} {alert['attack_type']} "
               f"/ {alert['severity']}")


def simulated_reputation_api(src_ip, severity, anomaly, past_count,
                             allow_failure=False):
    time.sleep(random.uniform(0.05, 0.25))
    if allow_failure and random.random() < 0.08:
        raise ConnectionError("SIMULATED reputation API failure")
    severity_points = {"High": 35, "Medium": 20, "Low": 8}
    blacklist = set(BLACKLIST.read_text().splitlines()) if BLACKLIST.exists() else set()
    return (severity_points.get(severity, 5) + float(anomaly) * 0.35
            + (25 if src_ip in blacklist else 0) + min(past_count * 2, 20))


def estimate_risk_score(severity, anomaly):
    severity_points = {"high": 35, "medium": 20, "low": 8}
    score = float(anomaly)
    if not math.isfinite(score):
        raise ValueError("Anomaly score must be finite")
    estimate = severity_points.get(str(severity).casefold(), 5) + score * 0.35
    return round(max(0, min(100, estimate)), 2)


def soar_enrich(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    con = db()
    past = con.execute("SELECT COUNT(*) FROM alert_history "
                       "WHERE src_ip=? AND alert_id<?",
                       (alert["src_ip"], alert["id"])).fetchone()[0]
    con.close()
    score = simulated_reputation_api(alert["src_ip"], alert["severity"], alert["anomaly"], past)
    score = round(max(0, min(100, score)), 2)
    update_alert(alert["id"], risk_score=score)
    ctx["log"](f"SIMULATED reputation API: risk={score}, past alerts={past}")


def soar_decide(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    threshold = float(ctx["params"].get("threshold", 60))
    score = float(alert["risk_score"] or 0)
    if score >= threshold:
        ctx["log"](f"DECIDE: risk {score} >= {threshold}; continue")
        return "continue"
    ctx["log"](f"DECIDE: resolved: low risk ({score} < {threshold})")
    return "resolved_low_risk"


def soar_block_ip(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    con = db()
    con.execute("""INSERT INTO blocked_ips(ip,reason,ts,playbook_run_id)
        VALUES (?,?,?,?)
        ON CONFLICT(ip) DO UPDATE SET reason=excluded.reason,
        ts=excluded.ts,playbook_run_id=excluded.playbook_run_id""",
        (alert["src_ip"], f"SOAR playbook: {alert['attack_type']}",
         database.utc_now(), ctx["run_id"]))
    con.commit()
    con.close()
    ctx["log"](f"SIMULATED firewall: blocked {alert['src_ip']}")


def soar_isolate_host(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    con = db()
    con.execute("INSERT INTO isolated_hosts(alert_id,src_ip,status,ts,"
                "playbook_run_id) VALUES (?,?,?,?,?)",
                (alert["id"], alert["src_ip"], "isolated",
                 database.utc_now(), ctx["run_id"]))
    con.commit()
    con.close()
    ctx["log"](f"SIMULATED host isolation: {alert['src_ip']}")


def soar_notify(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    message = f"SOAR mini: {alert['attack_type']} alert #{alert['id']} "
    message += f"from {alert['src_ip']} ({alert['severity']})"
    con = db()
    con.execute("INSERT INTO notifications(alert_id,channel,message,status,ts)"
                " VALUES (?,?,?,?,?)",
                (alert["id"], "simulated email/Slack", message, "sent",
                 database.utc_now()))
    con.commit()
    con.close()
    ctx["log"]("SIMULATED email/Slack notification sent")


def soar_ticket(ctx):
    alert = alert_data(ctx["params"]["alert_id"])
    con = db()
    con.execute("""INSERT INTO tickets(alert_id,title,severity,status,ts)
        VALUES (?,?,?,?,?)
        ON CONFLICT(alert_id) DO UPDATE SET title=excluded.title,
        severity=excluded.severity,status=excluded.status,ts=excluded.ts""",
        (alert["id"], f"Investigate {alert['attack_type']} alert #{alert['id']}",
         alert["severity"], "open", database.utc_now()))
    con.commit()
    con.close()
    ctx["log"](f"Ticket created for alert #{alert['id']}")


def file_sensor(ctx):
    target = BASE / "data" / "sensor_ready.txt"
    deadline = time.time() + 30
    while time.time() < deadline:
        if target.exists():
            ctx["log"](f"Sensor: file appeared at {target}")
            return
        time.sleep(ctx["params"].get("poke_interval", 1))
    raise TimeoutError("Sensor timeout waiting for file")


def sql_sensor(ctx):
    con = database.connection()
    deadline = time.time() + 30
    while time.time() < deadline:
        con.execute("SELECT 1")
        if con.execute("SELECT COUNT(*) FROM alerts").fetchone()[0] >= int(
                ctx["params"].get("min_alerts", 1)):
            con.close()
            ctx["log"]("Sensor: SQL condition satisfied")
            return
        time.sleep(ctx["params"].get("poke_interval", 1))
    con.close()
    raise TimeoutError("Sensor timeout waiting for SQL condition")


# -------------------------------------------------------------- streaming
def stream_cyber(ctx):
    from pipelines.streaming.runner import run_stream
    return run_stream(ctx)


def generic_ingest(ctx):
    """Ingest one user-configured dataset without changing legacy pipelines."""
    from pipelines.batch.runner import run_batch
    with open(Path(__file__).parent / "config.json", encoding="utf-8") as handle:
        config = json.load(handle)
    ctx["batch_size"] = max(1, int(config.get("data_ingest_batch_size", 500)))
    ctx["timeout"] = max(1, int(config.get("data_api_timeout_seconds", 10)))
    ctx["max_bytes"] = max(0, int(config.get("data_api_max_bytes", 10*1024*1024)))
    return run_batch(ctx, strategy="etl",
                     batch_size=ctx["batch_size"])


def generic_prepare_dataset(ctx):
    """Check the selected catalog dataset before the ingestion task starts."""
    import generic_data
    dataset_id = ctx["params"]["dataset_id"]
    dataset = generic_data.get_dataset(dataset_id)
    if not dataset:
        raise ValueError("Dataset not found")
    if dataset["format"] not in {"csv", "json"}:
        raise ValueError("Unsupported dataset format")
    if dataset["source_kind"] not in {"upload", "sample", "rest", "database"}:
        raise ValueError("Unsupported dataset source")
    ctx["log"](
        f"Prepared dataset {dataset['name']} ({dataset['source_kind']} "
        f"{dataset['format']}, {len(dataset['headers'])} columns)")
    return {"dataset_id": dataset_id, "dataset_name": dataset["name"],
            "dataset_format": dataset["format"],
            "dataset_source": dataset["source_kind"]}


def generic_summarize_ingestion(ctx):
    """Report persisted ingestion counts for the current run."""
    row = database.fetch_one(
        "SELECT processed,successful,failed,status FROM dataset_ingestions "
        "WHERE run_id=?", (ctx["run_id"],))
    if not row:
        raise ValueError("Ingestion summary was not recorded")
    summary = {"processed": int(row["processed"] or 0),
               "accepted": int(row["successful"] or 0),
               "rejected": int(row["failed"] or 0),
               "status": row["status"]}
    ctx["log"](
        "Ingestion summary: "
        f"{summary['processed']} examined, {summary['accepted']} accepted, "
        f"{summary['rejected']} rejected")
    return summary


def sample_customers_orders_etl(ctx):
    import sample_demos
    return sample_demos.run_customers_orders_etl(ctx)


def sample_products_orders_elt_load(ctx):
    import sample_demos
    return sample_demos.run_products_orders_elt_load(ctx)


def sample_products_orders_elt_transform(ctx):
    import sample_demos
    return sample_demos.run_products_orders_elt_transform(ctx)


def sample_data_quality(ctx):
    import sample_demos
    return sample_demos.run_sample_data_quality(ctx)


def playbook(name, description, tasks):
    return Pipeline(name, description, tasks, every_s=0, kind="playbook", params={
        "alert_id": {"type": "int", "required": True, "range": [1, 2**63 - 1]},
        "threshold": {"type": "float", "default": 60, "range": [0, 100]},
    })


def task(name, fn, retries=0, retry_delay=1, timeout=3, depends_on=None,
         trigger_rule="all_success", pool="default", priority=10):
    return Task(name, fn, retries=retries, retry_delay=retry_delay,
                timeout=timeout, depends_on=depends_on or [],
                trigger_rule=trigger_rule, pool=pool, priority=priority)


PIPELINES = {p.name: p for p in [
    Pipeline("etl_cyber", "Original ETL batch", [
        Task("extract", etl_extract),
        Task("transform", etl_transform, depends_on=["extract"]),
        Task("validate", etl_validate, depends_on=["transform"]),
        Task("load", etl_load, depends_on=["validate"])], every_s=120,
             params=ATTACK_PARAMS),
    Pipeline("elt_cyber", "ELT: load raw CSV rows, transform in SQL", [
        Task("extract", etl_extract),
        Task("load_raw", elt_load_raw, depends_on=["extract"]),
        Task("transform_sql", elt_transform_sql, depends_on=["load_raw"])],
        every_s=120, kind="batch", params=ATTACK_PARAMS),
    Pipeline("resilience_demo", "Retry and timeout demo", [
        Task("flaky_extract", flaky_extract, retries=2, retry_delay=1),
        Task("process_day", process_day),
        Task("slow_task", slow_task, timeout=5),
        Task("report", report, always=True,
             depends_on=["flaky_extract", "process_day", "slow_task"])], every_s=300,
             concurrency_group="warehouse_daily"),
    Pipeline("backfill_incremental", "Incremental backfill", [
        Task("run", backfill_incremental)], every_s=60, concurrency_group="warehouse_daily",
        params={"batch_size": {"type": "int", "default": 3, "range": [1, 10000]}}),
    Pipeline("backfill_selective", "Selective backfill by days and attack type",
             [Task("run", backfill_selective)], every_s=0, concurrency_group="warehouse_daily",
             params={"days": {"type": "str_or_list", "required": True},
                     "attack_type": {"type": "str"}}),
    Pipeline("backfill_range", "Range backfill with chunk size",
             [Task("run", backfill_range)], every_s=0, concurrency_group="warehouse_daily",
             params={"start": {"type": "str", "required": True},
                     "end": {"type": "str", "required": True},
                     "chunk_size": {"type": "int", "default": 3, "range": [1, 10000]}}),
    Pipeline("reprocess_selective", "Reprocess selected days",
             [Task("run", reprocess_selective)], every_s=0, concurrency_group="warehouse_daily",
             params={"days": {"type": "str_or_list", "required": True}}),
    Pipeline("reprocess_errors", "Partial reprocessing", [
        Task("inject_errors", inject_errors),
        Task("detect", detect_errors, depends_on=["inject_errors"]),
        Task("fix", fix_errors, depends_on=["detect"])], every_s=300,
        concurrency_group="warehouse_daily"),
    Pipeline("long_job", "Long-running stop demo", [
        Task("work", long_job)], every_s=600),
    Pipeline("stream_cyber", "Checkpointed CSV replay",
             [Task("stream_consumer", stream_cyber)], every_s=0, kind="stream", params={
                 "dataset_id": CSV_DATASET_PARAM,
                 "source_id": {"type": "str", "allowed": ["cybersecurity_attacks"]},
                 "interval": {"type": "float", "default": 0.5, "range": [0.05, 3600]},
                 "batch_size": {"type": "int", "default": 1, "range": [1, 1000]},
                 "limit": {"type": "int", "default": 0, "range": [0, 10000000]},
                 "alert_mode": {"type": "str", "default": "high", "allowed": ["all", "high"]},
                 "auto_restart": {"type": "bool", "default": False},
                 "quality": {"type": "object", "default": {}},
             }),
     Pipeline("generic_ingest", "Prepare, ingest, and summarize CSV, JSON, or REST JSON datasets",
              [Task("ingest_dataset", generic_ingest, timeout=3600,
                    depends_on=["prepare_dataset"]),
               Task("prepare_dataset", generic_prepare_dataset),
               Task("summarize_ingestion", generic_summarize_ingestion,
                    depends_on=["ingest_dataset"])],
             every_s=0, kind="batch", params={
                 "dataset_id": {"type": "str", "required": True},
                 "error_policy": {"type": "str", "default": "fail", "allowed": ["fail", "continue"]},
                 "quality": {"type": "object", "default": {}},
                 "retry_errors_from": {"type": "int", "range": [1, 2**63-1]},
                 "incremental_field": {"type": "str"},
             }),
    Pipeline("sample_customers_orders_etl", "Sample Batch ETL: customers joined to orders", [
        Task("extract_validate_join_load", sample_customers_orders_etl, timeout=3600)],
        every_s=0, kind="batch"),
    Pipeline("sample_products_orders_elt", "Sample Batch ELT: SQL join of staged products and orders", [
        Task("load_raw", sample_products_orders_elt_load, timeout=3600),
        Task("transform_sql", sample_products_orders_elt_transform, timeout=3600,
             depends_on=["load_raw"])], every_s=0, kind="batch"),
    Pipeline("sample_data_quality", "Sample domain quality validation and quarantine", [
        Task("validate_quarantine_publish", sample_data_quality, timeout=3600)],
        every_s=0, kind="batch"),
    Pipeline("sensor_demo", "Wait for file or SQL condition",
             [Task("wait_for_file", file_sensor, timeout=35),
              Task("wait_for_sql", sql_sensor, timeout=35,
                   depends_on=["wait_for_file"])],
             every_s=0, kind="batch"),
    Pipeline("data_quality_demo", "CSV data quality checks",
             [Task("null_rate", quality_nulls, timeout=30),
              Task("duplicates", quality_duplicates, timeout=30,
                   depends_on=["null_rate"])],
             every_s=300, kind="batch", params={"dataset_id": {
                 **CSV_DATASET_PARAM, "required_columns": [column for column in COLS if column != "Protocol"],
             }}),
    playbook("respond_ddos", "Respond to DDoS", [
        task("detect", soar_detect, timeout=30),
        task("enrich", soar_enrich, retries=1, timeout=30,
             depends_on=["detect"]),
        task("decide", soar_decide, timeout=30, depends_on=["enrich"]),
        task("block_ip", soar_block_ip, timeout=30, depends_on=["decide"]),
        task("notify", soar_notify, retries=1, timeout=30,
             depends_on=["block_ip"]),
        task("create_ticket", soar_ticket, timeout=30, depends_on=["notify"]),
    ]),
    playbook("respond_malware", "Respond to Malware", [
        task("detect", soar_detect, timeout=30),
        task("enrich", soar_enrich, retries=1, timeout=30,
             depends_on=["detect"]),
        task("decide", soar_decide, timeout=30, depends_on=["enrich"]),
        task("isolate_host", soar_isolate_host, timeout=30,
             depends_on=["decide"]),
        task("notify", soar_notify, retries=1, timeout=30,
             depends_on=["isolate_host"]),
        task("create_ticket", soar_ticket, timeout=30, depends_on=["notify"]),
    ]),
    playbook("respond_intrusion", "Respond to Intrusion", [
        task("detect", soar_detect, timeout=30),
        task("enrich", soar_enrich, retries=1, timeout=30,
             depends_on=["detect"]),
        task("decide", soar_decide, timeout=30, depends_on=["enrich"]),
        task("block_ip", soar_block_ip, timeout=30, depends_on=["decide"]),
        task("notify", soar_notify, retries=1, timeout=30,
             depends_on=["block_ip"]),
        task("create_ticket", soar_ticket, timeout=30, depends_on=["notify"]),
    ]),
]}


def validate_pipeline_registry(pipelines):
    """Validate DAG structure, trigger rules, concurrency, and resource pools."""
    allowed_rules = {"all_success", "all_done", "one_failed", "none_failed"}
    for registered_name, pipeline in pipelines.items():
        if registered_name != pipeline.name:
            raise ValueError(
                f"Registry key {registered_name!r} does not match pipeline "
                f"name {pipeline.name!r}")
        names = [t.name for t in pipeline.tasks]
        if len(names) != len(set(names)):
            raise ValueError(f"{pipeline.name} contains duplicate task names")
        known = set(names)
        if (isinstance(pipeline.max_parallel_tasks, bool)
                or not isinstance(pipeline.max_parallel_tasks, int)
                or pipeline.max_parallel_tasks < 1):
            raise ValueError(
                f"{pipeline.name}.max_parallel_tasks must be a positive integer")
        for pool_name, limit in (pipeline.pool_limits or {}).items():
            if (not pool_name or isinstance(limit, bool)
                    or not isinstance(limit, int) or limit < 1):
                raise ValueError(
                    f"{pipeline.name} has an invalid limit for pool {pool_name!r}")
        if (isinstance(pipeline.max_active_runs, bool)
                or not isinstance(pipeline.max_active_runs, int)
                or pipeline.max_active_runs < 1):
            raise ValueError(
                f"{pipeline.name}.max_active_runs must be a positive integer")
        visiting, visited = set(), set()

        def visit(name):
            if name in visiting:
                raise ValueError(f"CYCLE: pipeline {pipeline.name} contains a task cycle")
            if name in visited:
                return
            visiting.add(name)
            task = next(t for t in pipeline.tasks if t.name == name)
            if task.trigger_rule not in allowed_rules:
                raise ValueError(f"Invalid trigger rule {task.trigger_rule}")
            if (isinstance(task.retries, bool) or not isinstance(task.retries, int)
                    or task.retries < 0):
                raise ValueError(f"{pipeline.name}.{task.name} retries cannot be negative")
            if (task.timeout is not None
                    and (isinstance(task.timeout, bool)
                         or not isinstance(task.timeout, (int, float))
                         or task.timeout <= 0)):
                raise ValueError(f"{pipeline.name}.{task.name} timeout must be positive")
            if (isinstance(task.priority, bool)
                    or not isinstance(task.priority, int)):
                raise ValueError(
                    f"{pipeline.name}.{task.name} priority must be an integer")
            if not task.pool:
                raise ValueError(f"{pipeline.name}.{task.name} pool cannot be empty")
            for dependency in task.depends_on or []:
                if dependency not in known:
                    raise ValueError(
                        f"{pipeline.name}.{task.name} depends on unknown task {dependency}")
                if dependency == name:
                    raise ValueError(
                        f"{pipeline.name}.{task.name} cannot depend on itself")
                visit(dependency)
            visiting.remove(name)
            visited.add(name)

        for task in pipeline.tasks:
            visit(task.name)
    return pipelines


validate_pipeline_registry(PIPELINES)
