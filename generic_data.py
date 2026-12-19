"""Persistence, mapping, rule validation, and ingestion for generic datasets."""
import hashlib
import json
import math
import os
import uuid
from pathlib import Path
from itertools import islice

import connectors
import db as database
from pipelines import WORK
from quality import record_error, validate_record_errors, validate_spec


UPLOAD_DIR = Path(os.environ.get("DATA_UPLOAD_DIR", WORK / "uploads")).expanduser()
MAPPING_FIELDS = ("timestamp", "source", "category", "score")
RULE_ACTIONS = {"audit", "log", "ticket"}


def _now():
    return database.utc_now()


def _json_param():
    return "?::jsonb" if database.is_postgres() else "?"


def _decode(value):
    return connectors.decode_json(value)


def _dataset(row):
    if not row:
        return None
    result = dict(row)
    result["headers"] = _decode(result["headers"])
    result["mapping"] = _decode(result["mapping"])
    result["key_columns"] = _decode(result["key_columns"])
    return result


def get_dataset(dataset_id):
    row = database.fetch_one("SELECT * FROM datasets WHERE id=?", (dataset_id,))
    return _dataset(row)


def list_datasets():
    rows = database.fetch_all("SELECT * FROM datasets ORDER BY created_at DESC")
    return [_dataset(row) for row in rows]


def dashboard_summary():
    totals = database.fetch_one(
        "SELECT COUNT(*) AS dataset_count,"
        "COALESCE(SUM(row_count),0) AS imported_records FROM datasets")
    latest = database.fetch_one(
        "SELECT id,name,format,status,row_count,created_at FROM datasets "
        "ORDER BY created_at DESC LIMIT 1")
    latest_run = database.fetch_one(
        "SELECT i.run_id AS id,i.dataset_id,r.status,i.started,i.ended "
        "FROM dataset_ingestions i JOIN runs r ON i.run_id=r.id "
        "WHERE i.dataset_id=? ORDER BY i.run_id DESC LIMIT 1",
        (latest["id"],)) if latest else None
    return {
        "dataset_count": int(totals["dataset_count"] or 0),
        "imported_records": int(totals["imported_records"] or 0),
        "latest_dataset": dict(latest) if latest else None,
        "latest_run": dict(latest_run) if latest_run else None,
    }


def default_mapping(headers):
    configured = json.loads(
        (Path(__file__).parent / "config.json").read_text(encoding="utf-8")
    ).get("cybersecurity_mapping", {})
    if all(configured.get(key) in headers
           for key in ("timestamp", "source", "category", "score")):
        return configured
    return {key: None for key in MAPPING_FIELDS}


def _insert_dataset(name, file_format, source_kind, source_uri, headers):
    dataset_id = str(uuid.uuid4())
    mapping = default_mapping(headers)
    query = ("INSERT INTO datasets"
             "(id,name,format,source_kind,source_uri,headers,mapping,status,"
             "row_count,created_at) VALUES (?,?,?,?,?,"
             f"{_json_param()},{_json_param()},'ready',0,?)")
    database.execute(query, (
        dataset_id, name[:255], file_format, source_kind, source_uri,
        connectors.encode_json(headers), connectors.encode_json(mapping), _now()))
    return get_dataset(dataset_id)


def _upload_details(filename, file_format):
    if file_format not in ("csv", "json"):
        raise ValueError("Only CSV and JSON uploads are supported")
    safe_name = str(filename).replace("\\", "/").rsplit("/", 1)[-1].strip()
    if not safe_name or "\x00" in safe_name:
        raise ValueError("Invalid uploaded filename")
    extension = Path(safe_name).suffix.lower()
    if extension != f".{file_format}":
        raise ValueError("File extension does not match its format")
    return safe_name


def _finish_upload(safe_name, file_format, stored_path):
    headers, preview = connectors.preview_records(
        path=stored_path, file_format=file_format, limit=20)
    if not headers:
        raise ValueError("Dataset must contain at least one column")
    dataset = _insert_dataset(
        safe_name, file_format, "upload", str(stored_path.resolve()), headers)
    return dataset, preview


def create_uploaded_dataset(filename, file_content, file_format):
    safe_name = _upload_details(filename, file_format)
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    stored_path = UPLOAD_DIR / f"{uuid.uuid4().hex}.{file_format}"
    try:
        with stored_path.open("xb") as handle:
            handle.write(file_content)
        return _finish_upload(safe_name, file_format, stored_path)
    except BaseException:
        stored_path.unlink(missing_ok=True)
        raise


def create_uploaded_dataset_from_stream(
        filename, stream, content_length, file_format, max_bytes=0):
    safe_name = _upload_details(filename, file_format)
    if content_length <= 0:
        raise ValueError("Uploaded file is empty")
    if max_bytes and content_length > max_bytes:
        raise ValueError(f"Upload exceeds the configured {max_bytes}-byte limit")
    UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
    stored_path = UPLOAD_DIR / f"{uuid.uuid4().hex}.{file_format}"
    try:
        remaining = content_length
        with stored_path.open("xb") as handle:
            while remaining:
                chunk = stream.read(min(1024 * 1024, remaining))
                if not chunk:
                    raise ValueError("Incomplete upload body")
                handle.write(chunk)
                remaining -= len(chunk)
        return _finish_upload(safe_name, file_format, stored_path)
    except BaseException:
        stored_path.unlink(missing_ok=True)
        raise


def create_rest_dataset(name, url, timeout=10, max_bytes=10 * 1024 * 1024):
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Dataset name is required")
    if not isinstance(url, str):
        raise ValueError("REST URL must be a string")
    records = connectors.fetch_json_records(url, timeout, max_bytes)
    if not records:
        raise ValueError("REST endpoint returned no records")
    headers, preview = connectors.preview_records(records=records, limit=20)
    if not headers:
        raise ValueError("REST records must contain at least one column")
    dataset = _insert_dataset(name.strip(), "json", "rest", url, headers)
    return dataset, preview


def create_database_dataset(name, source):
    if not isinstance(name, str) or not name.strip():
        raise ValueError("Dataset name is required")
    records = connectors.database_records(source)
    try:
        headers, preview = connectors.preview_records(records=islice(records, 20))
    finally:
        records.close()
    if not headers:
        raise ValueError("Database source returned no records")
    dataset = _insert_dataset(name.strip(), "json", "database", source, headers)
    save_mapping(dataset["id"], dataset["mapping"], list(connectors.DATABASE_SOURCES[source]))
    return get_dataset(dataset["id"]), preview


def _upload_path(dataset):
    source_path = Path(dataset["source_uri"]).resolve()
    if not source_path.is_relative_to(UPLOAD_DIR.resolve()):
        raise ValueError("Dataset upload path is outside the configured upload directory")
    return source_path


def csv_dataset_path(dataset_id):
    dataset = get_dataset(dataset_id)
    if not dataset:
        raise ValueError("Dataset not found")
    if dataset["format"] == "csv":
        if dataset["source_kind"] == "upload":
            return _upload_path(dataset)
        if dataset["source_kind"] == "sample":
            from sample_demos import sample_path
            return sample_path(dataset["source_uri"])
    raise ValueError("This workflow requires an uploaded or sample CSV dataset")


def source_records(dataset, timeout=10, max_bytes=10*1024*1024):
    if dataset["source_kind"] == "upload":
        yield from connectors.iter_records(path=_upload_path(dataset), file_format=dataset["format"])
    elif dataset["source_kind"] == "sample":
        from sample_demos import sample_path
        yield from connectors.iter_records(
            path=sample_path(dataset["source_uri"]), file_format=dataset["format"])
    elif dataset["source_kind"] == "workflow":
        with database.connection() as con:
            cursor = con.execute(
                "SELECT payload FROM dataset_events WHERE dataset_id=? ORDER BY row_number",
                (dataset["id"],))
            while rows := cursor.fetchmany(500):
                for row in rows:
                    yield _decode(row["payload"])
    elif dataset["source_kind"] == "rest":
        yield from connectors.fetch_json_records(dataset["source_uri"], timeout, max_bytes)
    elif dataset["source_kind"] == "database":
        yield from connectors.database_records(dataset["source_uri"])
    else:
        raise ValueError("Unknown dataset source kind")


def ingestion_history(dataset_id):
    return database.fetch_all(
        "SELECT * FROM dataset_ingestions WHERE dataset_id=? ORDER BY run_id DESC LIMIT 100",
        (dataset_id,))


def retry_records(dataset_id, run_id):
    previous = database.fetch_one(
        "SELECT status FROM dataset_ingestions WHERE dataset_id=? AND run_id=?",
        (dataset_id, run_id))
    if not previous or previous["status"] == "processing":
        raise ValueError("Choose a completed ingestion for this dataset")
    found = False
    with database.connection() as con:
        cursor = con.execute("SELECT payload FROM record_errors WHERE dataset_id=? AND run_id=? "
                             "AND payload IS NOT NULL ORDER BY id", (dataset_id, run_id))
        while rows := cursor.fetchmany(500):
            found = True
            for row in rows:
                yield _decode(row[0])
    if not found:
        raise ValueError("The selected run has no captured records to reprocess")


def save_mapping(dataset_id, mapping, key_columns=None):
    dataset = get_dataset(dataset_id)
    if not dataset:
        raise KeyError("Dataset not found")
    if not isinstance(mapping, dict) or set(mapping) != set(MAPPING_FIELDS):
        raise ValueError("Mapping must define timestamp, source, category, and score")
    headers = dataset["headers"]
    cleaned = {}
    for field in MAPPING_FIELDS:
        column = mapping[field]
        if column in ("", None):
            cleaned[field] = None
        elif not isinstance(column, str) or column not in headers:
            raise ValueError(f"Unknown column for {field}")
        else:
            cleaned[field] = column
    with database.transaction(immediate=True) as con:
        database.lock_key(con, f"miniflow:dataset:{dataset_id}")
        current = con.execute("SELECT status,row_count,key_columns FROM datasets WHERE id=?",
                              (dataset_id,)).fetchone()
        if current["status"] == "processing":
            raise ValueError("Wait for ingestion to finish before editing the mapping")
        keys = _decode(current["key_columns"])
        if key_columns is not None:
            if (not isinstance(key_columns, list) or not all(
                    isinstance(column, str) and column in headers for column in key_columns)
                    or len(set(key_columns)) != len(key_columns)):
                raise ValueError("Identity columns must be unique detected source columns")
            if current["row_count"] and keys != key_columns:
                raise ValueError("Set identity columns before the first ingest")
            keys = key_columns
        query = "UPDATE datasets SET mapping=" + _json_param() + ",key_columns=? WHERE id=?"
        con.execute(query, (connectors.encode_json(cleaned), connectors.encode_json(keys), dataset_id))
    return get_dataset(dataset_id)


def add_rule(dataset_id, field, operator, value, action):
    dataset = get_dataset(dataset_id)
    if not dataset:
        raise KeyError("Dataset not found")
    if not isinstance(field, str) or field not in ("score", "category"):
        raise ValueError("Rules can target score or category")
    if not isinstance(operator, str) or operator != (
            "gte" if field == "score" else "eq"):
        raise ValueError("Score rules use >=; category rules use ==")
    if not dataset["mapping"].get(field):
        raise ValueError(f"Map a dataset column to {field} before adding this rule")
    if not isinstance(action, str) or action not in RULE_ACTIONS:
        raise ValueError("Action must be audit, log, or ticket")
    if field == "score":
        try:
            numeric_value = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError("Score threshold must be numeric") from exc
        if not math.isfinite(numeric_value):
            raise ValueError("Score threshold must be finite")
        value = repr(numeric_value)
    elif not isinstance(value, str) or not value:
        raise ValueError("Category rule value is required")
    statement = ("INSERT INTO dataset_rules"
                 "(dataset_id,field,operator,rule_value,action,enabled,created_at) "
                 "VALUES (?,?,?,?,?,1,?)")
    if database.is_postgres():
        statement += " RETURNING id"
    result = database.execute(statement, (
        dataset_id, field, operator, value, action, _now()))
    return database.fetch_one(
        "SELECT * FROM dataset_rules WHERE id=?", (result["lastrowid"],))


def list_rules(dataset_id):
    if not get_dataset(dataset_id):
        raise KeyError("Dataset not found")
    return database.fetch_all(
        "SELECT * FROM dataset_rules WHERE dataset_id=? ORDER BY id DESC",
        (dataset_id,))


def dataset_records(dataset_id, limit=50):
    if not get_dataset(dataset_id):
        raise KeyError("Dataset not found")
    limit = max(1, min(int(limit), 200))
    rows = database.fetch_all(
        "SELECT id,row_number,timestamp_value,source_value,category_value,score,"
        "payload,created_at FROM dataset_events WHERE dataset_id=? "
        "ORDER BY row_number DESC LIMIT ?",
        (dataset_id, limit))
    for row in rows:
        row["payload"] = _decode(row["payload"])
    return rows


def _text_value(value):
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return connectors.encode_json(value)


def _mapped_values(record, mapping, row_number):
    values = {}
    for field, column in mapping.items():
        values[field] = record.get(column) if column else None
    score = values.get("score")
    if score in (None, ""):
        score = None
    else:
        if isinstance(score, bool):
            raise ValueError(f"Row {row_number}: score must be numeric")
        try:
            score = float(score)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Row {row_number}: score must be numeric") from exc
        if not math.isfinite(score):
            raise ValueError(f"Row {row_number}: score must be finite")
    return (
        _text_value(values.get("timestamp")),
        _text_value(values.get("source")),
        _text_value(values.get("category")),
        score,
    )


def _rule_matches(rule, score, category):
    if rule["field"] == "score":
        return score is not None and score >= float(rule["rule_value"])
    return category is not None and category == rule["rule_value"]


def _apply_rules(con, dataset_id, event_id, score, category, rules, run_id):
    for rule in rules:
        if not _rule_matches(rule, score, category):
            continue
        inserted = con.execute(
            "INSERT INTO dataset_rule_results"
            "(rule_id,dataset_id,event_id,created_at) VALUES (?,?,?,?) "
            "ON CONFLICT(rule_id,event_id) DO NOTHING",
            (rule["id"], dataset_id, event_id, _now()))
        if inserted.rowcount != 1:
            continue
        details = (f"rule={rule['id']}, dataset={dataset_id}, "
                   f"event={event_id}, action={rule['action']}")
        if rule["action"] == "audit":
            con.execute(
                "INSERT INTO audit(ts,actor,action,entity,entity_id,details) "
                "VALUES (?,?,?,?,?,?)",
                (_now(), "dataset_rule", "rule_triggered", "dataset_event",
                 str(event_id), details))
        elif rule["action"] == "log":
            con.execute(
                "INSERT INTO events(ts,kind,pipeline,run_id,msg) VALUES (?,?,?,?,?)",
                (_now(), "generic_rule_triggered", "generic_ingest", run_id,
                 details))
        elif rule["action"] == "ticket":
            title = f"Dataset event {event_id}"
            if category:
                title = f"{category}: event {event_id}"
            con.execute(
                "INSERT INTO dataset_tickets"
                "(rule_id,dataset_id,event_id,title,status,created_at) "
                "VALUES (?,?,?,?,'open',?) "
                "ON CONFLICT(rule_id,event_id) DO NOTHING",
                (rule["id"], dataset_id, event_id, title[:255], _now()))


def _fingerprint(record, keys):
    if keys and any(record.get(key) in (None, "") for key in keys):
        raise ValueError("Identity columns must have a value")
    value = [record[key] for key in keys] if keys else record
    encoded = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
                         allow_nan=False)
    return hashlib.sha256(encoded.encode("utf-8")).hexdigest()


def _claim_ingestion(ctx, dataset_id):
    with database.transaction(immediate=True) as con:
        database.lock_key(con, f"miniflow:dataset:{dataset_id}")
        dataset = _dataset(con.execute("SELECT * FROM datasets WHERE id=?", (dataset_id,)).fetchone())
        if not dataset:
            raise ValueError("Dataset not found")
        if dataset["status"] == "processing":
            raise ValueError("Another ingestion is processing this dataset")
        con.execute("UPDATE datasets SET status='processing' WHERE id=?", (dataset_id,))
        con.execute("INSERT INTO dataset_ingestions(run_id,dataset_id,status,started) "
                    "VALUES (?,?,'processing',?) ON CONFLICT(run_id) DO UPDATE SET "
                    "status='processing',processed=0,successful=0,failed=0,ended=NULL,error=NULL",
                    (ctx["run_id"], dataset_id, _now()))
        # Give previously imported events an identity without losing historical rows or actions.
        cursor = con.execute("SELECT id,payload FROM dataset_events WHERE dataset_id=? "
                             "AND fingerprint IS NULL ORDER BY id", (dataset_id,))
        while rows := cursor.fetchmany(500):
            for event in rows:
                fingerprint = _fingerprint(_decode(event["payload"]), dataset["key_columns"])
                con.execute("UPDATE dataset_events SET fingerprint=? WHERE id=? AND NOT EXISTS "
                            "(SELECT 1 FROM dataset_events WHERE dataset_id=? AND fingerprint=?)",
                            (fingerprint, event["id"], dataset_id, fingerprint))
        return dataset


def _record_batch(ctx, dataset, rules, records, row_offset, spec, fail_fast):
    accepted, rejected = [], []
    for number, record in enumerate(records, start=row_offset + 1):
        try:
            errors = validate_record_errors(record, spec)
            if errors:
                raise ValueError("; ".join(errors))
            fingerprint = _fingerprint(record, dataset["key_columns"])
            values = _mapped_values(record, dataset["mapping"], number)
            accepted.append((fingerprint, *values, connectors.encode_json(record)))
        except (ValueError, TypeError, OverflowError) as exc:
            rejected.append((number, record, str(exc)))
            if fail_fast:
                accepted.clear()
                break
    attempted = number - row_offset

    dataset_id = dataset["id"]
    query = (
        "INSERT INTO dataset_events(dataset_id,row_number,fingerprint,timestamp_value,source_value,"
        f"category_value,score,payload,created_at) VALUES (?,?,?,?,?,?,?,{_json_param()},?) "
        "ON CONFLICT(dataset_id,fingerprint) DO UPDATE SET timestamp_value=excluded.timestamp_value,"
        "source_value=excluded.source_value,category_value=excluded.category_value,"
        "score=excluded.score,payload=excluded.payload RETURNING id")
    with database.transaction(immediate=True) as con:
        database.lock_key(con, f"miniflow:dataset:{dataset_id}")
        next_row = con.execute("SELECT COALESCE(MAX(row_number),0)+1 FROM dataset_events "
                               "WHERE dataset_id=?", (dataset_id,)).fetchone()[0]
        for fingerprint, timestamp, source, category, score, payload in accepted:
            result = con.execute(query, (dataset_id, next_row, fingerprint, timestamp, source,
                                        category, score, payload, _now())).fetchone()
            next_row += 1
            _apply_rules(con, dataset_id, result[0], score, category, rules, ctx["run_id"])
        for number, payload, error in rejected:
            record_error(con, ctx, number, error, payload, dataset_id)
            con.execute(
                "INSERT INTO quarantine(dataset_id,run_id,row_number,original_record,"
                "validation_errors,resolution_status,created_at) VALUES (?,?,?,?,?,?,?)",
                (dataset_id, ctx["run_id"], number,
                 json.dumps(payload, ensure_ascii=False, allow_nan=False),
                 json.dumps(error.split("; "), ensure_ascii=False),
                 "open", _now()))
        successful, failed = len(accepted), len(rejected)
        con.execute("UPDATE dataset_ingestions SET processed=processed+?,"
                    "successful=successful+?,failed=failed+? WHERE run_id=?",
                    (attempted, successful, failed, ctx["run_id"]))
        con.execute("UPDATE datasets SET row_count=(SELECT COUNT(*) FROM dataset_events "
                    "WHERE dataset_id=?) WHERE id=?", (dataset_id, dataset_id))
    if fail_fast and rejected:
        raise ValueError(rejected[0][2])


def _finish_ingestion(ctx, dataset_id, error=None, watermark=None):
    with database.transaction(immediate=True) as con:
        summary = con.execute("SELECT processed,successful,failed FROM dataset_ingestions "
                              "WHERE run_id=?", (ctx["run_id"],)).fetchone()
        successful, failed = summary["successful"], summary["failed"]
        status = "ready"
        if error or failed:
            status = "partial" if successful else "failed"
        quality_score = (
            round(100 * successful / summary["processed"], 2)
            if summary["processed"] else None)
        con.execute("UPDATE dataset_ingestions SET status=?,ended=?,error=? WHERE run_id=?",
                    ("success" if status == "ready" else status, _now(), error, ctx["run_id"]))
        con.execute("UPDATE datasets SET status=?,row_count=(SELECT COUNT(*) FROM dataset_events "
                    "WHERE dataset_id=?) WHERE id=?", (status, dataset_id, dataset_id))
        count = con.execute("SELECT row_count FROM datasets WHERE id=?", (dataset_id,)).fetchone()[0]
        details = json.dumps({
            "processed": summary["processed"], "accepted": successful,
            "rejected": failed, "quality_score": quality_score,
        }, allow_nan=False)
        con.execute(
            "DELETE FROM data_quality WHERE run_id=? AND task='ingest_dataset' "
            "AND check_name='record_quality'", (ctx["run_id"],))
        con.execute(
            "INSERT INTO data_quality(ts,run_id,task,check_name,status,metric,threshold,details)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (_now(), ctx["run_id"], "ingest_dataset", "record_quality",
             "failed" if error else "warning" if failed else "success",
             quality_score, 100, details))
        if watermark is not None and not error and not failed:
            from pipelines.batch.incremental import write_watermark
            write_watermark(con, dataset_id, watermark[0], watermark[1])
    return {"dataset_id": dataset_id, "processed": summary["processed"],
            "successful": successful, "failed": failed, "stored": count,
            "quality_score": quality_score}


def ingest_dataset(ctx, batch_size=500, timeout=10, max_bytes=10*1024*1024):
    params = ctx["params"]
    dataset_id = params["dataset_id"]
    spec = validate_spec(params.get("quality", {}))
    fail_fast = params.get("error_policy", "fail") == "fail"
    dataset = _claim_ingestion(ctx, dataset_id)
    incremental_field = params.get("incremental_field")
    tracker = None
    try:
        if incremental_field:
            if incremental_field not in dataset["headers"]:
                raise ValueError("Incremental field must be a detected dataset column")
            if not dataset["key_columns"]:
                raise ValueError("Set identity columns before incremental processing")
            from pipelines.batch.incremental import WatermarkTracker, get_watermark
            tracker = WatermarkTracker(
                incremental_field, dataset["key_columns"], get_watermark(dataset_id))
            spec = dict(spec)
            spec["required"] = list(dict.fromkeys(
                [*spec.get("required", []), incremental_field,
                 *dataset["key_columns"]]))
        rules = [rule for rule in list_rules(dataset_id) if rule["enabled"]]
        previous = params.get("retry_errors_from")
        if previous and tracker:
            raise ValueError("Incremental processing cannot be combined with rejected-record retry")
        records = (retry_records(dataset_id, previous) if previous else
                   source_records(dataset, timeout, max_bytes))
        processed = 0
        try:
            while True:
                batch = []
                while len(batch) < batch_size:
                    try:
                        record = next(records)
                    except StopIteration:
                        break
                    if tracker:
                        selected, _marker = tracker.select(record)
                        if not selected:
                            continue
                    batch.append(record)
                if not batch:
                    break
                _record_batch(ctx, dataset, rules, batch, processed, spec, fail_fast)
                processed += len(batch)
                ctx["log"](f"Processed batch through source row {processed}", "INFO")
        finally:
            records.close()
    except Exception as exc:
        _finish_ingestion(ctx, dataset_id, str(exc))
        raise
    watermark = None
    if tracker and tracker.latest is not None:
        watermark = tracker.latest
    return _finish_ingestion(ctx, dataset_id, watermark=watermark)
