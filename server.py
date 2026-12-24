"""
SOAR mini HTTP server.
Auth and validation hooks are intentionally modular for future authentication,
roles, CSRF protection, and HTTPS.
"""
import csv
from contextlib import closing
from itertools import islice
import ipaddress
import json
import os
import logging
import random
import re
import signal
import sys
import threading
import time
from email import policy
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlparse

sys.path.insert(0, str(Path(__file__).parent))
import db as database  # noqa: E402
from engine import Engine, MaxActiveRunsError, RecoveryConflictError  # noqa: E402
from pipelines import CSV, PIPELINES  # noqa: E402
from stream_progress import CONTINUE, REPLAY
import streaming as alert_stream  # noqa: E402
import generic_data  # noqa: E402
import kafka as kafka_connector  # noqa: E402
import sample_demos  # noqa: E402

ENGINE = None
KAFKA_CONSUMER = None
HTML = (Path(__file__).parent / "index.html").read_bytes()
CONFIG = json.loads((Path(__file__).parent / "config.json").read_text())
PORT = int(os.environ.get("SOAR_PORT", str(CONFIG["port"])))
HOST = os.environ.get("SOAR_HOST", CONFIG["host"])
HTTP_LOGGER = logging.getLogger("soar_mini.http")
DIAGNOSTIC_TEXT = re.compile(r"[\r\n]|(?:\b[A-Za-z]:[\\/]|\\\\|(?:^|\s)/[\w.]|\b[a-z]+://)")


def auth_hook(handler):
    """This single-user service accepts direct loopback clients only."""
    if urlparse(getattr(handler, "path", "")).path in (
            "/api/auth/login", "/api/auth/logout"):
        return True
    try:
        loopback = ipaddress.ip_address(handler.client_address[0]).is_loopback
    except ValueError:
        return False
    if not loopback:
        return False
    try:
        count = database.fetch_one("SELECT COUNT(*) AS n FROM users")
    except Exception:
        count = {"n": 0}
    if not count or count["n"] == 0:
        return True
    authorization = handler.headers.get("Authorization", "")
    token = authorization[7:] if authorization.startswith("Bearer ") else ""
    if not token:
        cookie = handler.headers.get("Cookie", "")
        for item in cookie.split(";"):
            key, _, value = item.strip().partition("=")
            if key == "miniflow_session":
                token = value
                break
    return bool(token and ENGINE and ENGINE.session_user(token))


def request_user(handler):
    authorization = handler.headers.get("Authorization", "")
    token = authorization[7:] if authorization.startswith("Bearer ") else ""
    if not token:
        cookie = handler.headers.get("Cookie", "")
        for item in cookie.split(";"):
            key, _, value = item.strip().partition("=")
            if key == "miniflow_session":
                token = value
                break
    return ENGINE.session_user(token) if token and ENGINE else None


def authorize(handler, allowed_roles):
    if not hasattr(ENGINE, "session_user"):
        return True
    try:
        count = database.fetch_one("SELECT COUNT(*) AS n FROM users")
        if not count or count["n"] == 0:
            return True
    except Exception:
        return False
    user = request_user(handler)
    return bool(user and user["role"] in allowed_roles)


def safe_origin(handler):
    # A local peer or forwarded request does not make the Host header trustworthy.
    if handler.headers.get("Forwarded") or handler.headers.get("X-Forwarded-For"):
        return False
    try:
        host = urlparse("//" + handler.headers.get("Host", "")).hostname
        if host not in {"localhost", "127.0.0.1", "::1"}:
            return False
        origin = handler.headers.get("Origin")
        if origin:
            address = urlparse(origin)
            return address.scheme == "http" and address.netloc.lower() == handler.headers["Host"].lower()
        return handler.headers.get("Sec-Fetch-Site") not in {"cross-site", "same-site"}
    except ValueError:
        return False


def upload_limit():
    hard_limit = max(1, int(os.environ.get("MINIFLOW_UPLOAD_MAX_BYTES", 1024**3)))
    configured = int(CONFIG.get("data_upload_max_bytes", 0))
    return min(hard_limit, configured) if configured > 0 else hard_limit


def validate_json(body, required=()):
    """Central input validation hook for future strict schemas."""
    if not isinstance(body, dict):
        raise ValueError("JSON body must be an object")
    missing = [key for key in required if key not in body]
    if missing:
        raise ValueError("Missing fields: " + ", ".join(missing))
    return body


def public_dataset(dataset):
    """Hide stored paths and REST URLs from API responses."""
    return {key: dataset[key] for key in (
        "id", "name", "format", "source_kind", "headers", "mapping",
        "status", "row_count", "created_at", "key_columns") if key in dataset}


def dashboard_error(error):
    if not error:
        return None
    text = str(error).casefold()
    timeout = re.search(r"timeout: exceeded ([\d.]+) seconds", text)
    if timeout:
        return f"The task exceeded its {timeout[1]} second time limit."
    if "worker did not start" in text:
        return "The worker did not start in time. Try running again."
    if "source changed" in text:
        return "The source changed. Choose Replay from beginning to use it."
    if "missing required columns" in text or "missing columns" in text:
        return "Required columns are missing from the input. Check the dataset columns."
    if "no records" in text:
        return "The input source has no records."
    if "filenotfounderror" in text or "no such file" in text or "csv is unavailable" in text:
        return "The input file could not be opened. Check the selected data source."
    if "valueerror" in text or "quality" in text or "validation" in text:
        return "Input validation failed. Check the dataset mapping and quality rules."
    if "interrupted by server shutdown" in text:
        return "The run was interrupted when MiniFlow shut down."
    return "Execution failed. Review the task activity for this run."


def dashboard_logs(logs):
    visible = []
    for log in logs:
        message = (log["msg"] or "").strip()
        if not message or log["level"] == "DEBUG" or DIAGNOSTIC_TEXT.search(message):
            continue
        row = {key: log[key] for key in ("ts", "level", "task", "run_id")}
        row["msg"] = dashboard_error(message) if row["level"] == "ERROR" else message
        visible.append(row)
    return visible


def public_quality_rows(rows):
    """Expose a concise, path-safe task failure reason with each quality check."""
    visible = []
    for row in rows:
        item = dict(row)
        error = item.pop("task_error", None)
        item["cause"] = dashboard_error(error) if error else None
        visible.append(item)
    return visible


def dashboard_run_detail(detail):
    run = detail["run"]
    run_fields = ("id", "pipeline", "status", "category", "recovery_mode", "source_run_id",
                  "duration", "interrupted")
    tasks = []
    metric_fields = ("processed", "successful", "failed", "skipped", "stored", "output_rows",
                     "quarantined", "quality_score", "products_loaded", "orders_loaded")
    for task in detail["tasks"]:
        row = {key: task.get(key) for key in ("task", "status", "attempt", "started", "ended",
                                             "depends_on", "duration")}
        row["error"] = dashboard_error(task.get("error"))
        row["metrics"] = {key: task["metrics"][key] for key in metric_fields
                          if type(task.get("metrics", {}).get(key)) in (int, float)}
        tasks.append(row)
    attempts = [{**{key: row.get(key) for key in ("task", "attempt", "status", "started", "ended")},
                 "error": dashboard_error(row.get("error"))} for row in detail["attempts"]]
    return {"run": {**{key: run.get(key) for key in run_fields},
                    "error": dashboard_error(run.get("error"))},
            "tasks": tasks, "attempts": attempts, "logs": dashboard_logs(detail["logs"]),
            "graph_warning": detail["graph_warning"]}


def kafka_summary(status):
    with database.connection() as connection:
        accepted = connection.execute("SELECT COUNT(*) AS count, MAX(processed_at) AS latest "
                                      "FROM kafka_events WHERE topic=?", (status["topic"],)).fetchone()
        rejected = connection.execute("SELECT COUNT(*) AS count, MAX(created_at) AS latest "
                                      "FROM kafka_dlq WHERE topic=?", (status["topic"],)).fetchone()
    latest = max(filter(None, (accepted["latest"], rejected["latest"])), default=None)
    return {"status": status["status"], "running": status.get("running", False),
            "connection_state": status.get("connection_state", "stopped"),
            "accepted": accepted["count"], "rejected": rejected["count"], "latest_activity": latest,
            "received": status.get("received", 0), "processed": status.get("processed", 0),
            "failed": status.get("failed", 0), "duplicates": status.get("duplicates", 0),
            "last_error": status.get("last_error")}


def auto_dispatch_loop():
    while not ENGINE._shutdown.is_set():
        try:
            for alert in ENGINE.pending_auto_alerts():
                ENGINE.dispatch_alert(alert["id"])
            ENGINE.evaluate_alert_rules()
        except Exception as exc:
            ENGINE.audit("system", "auto_dispatch_error", "system", "", str(exc))
        ENGINE._shutdown.wait(1)


def simulate_attack():
    if not CSV.is_file():
        raise FileNotFoundError(
            f"Dataset not found at {CSV}. Set DATASET_PATH or PROJECT_DIR.")
    with open(CSV, newline="", encoding="utf-8-sig") as handle:
        rows = list(csv.DictReader(handle))
    if not rows:
        raise ValueError(f"Dataset contains no attack rows: {CSV}")
    row = random.choice(rows)
    values = alert_stream.event_values(row)
    return ENGINE.create_alert({
        "ts": database.utc_now(),
        **values,
    }, source="simulate")


class Handler(BaseHTTPRequestHandler):
    timeout = 30

    def log_message(self, *_args):
        pass

    def _send(self, code, body, ctype="application/json", headers=None):
        if isinstance(body, bytes):
            data = body
        elif ctype.startswith("application/json"):
            data = json.dumps(body, allow_nan=False).encode()
        else:
            data = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Cache-Control", "no-store")
        for name, value in (headers or {}).items():
            self.send_header(name, value)
        cookie = getattr(self, "_response_cookie", None)
        if cookie:
            self.send_header("Set-Cookie", cookie)
            self._response_cookie = None
        self.end_headers()
        self.wfile.write(data)

    def _csv_export(self, rows, fieldnames=None, filename="miniflow-export.csv",
                    utf8_bom=False):
        from io import StringIO
        output = StringIO(newline="")
        if utf8_bom:
            output.write("\ufeff")
        if rows or fieldnames:
            writer = csv.DictWriter(
                output, fieldnames=fieldnames or rows[0].keys(), extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow({key: "'" + value if isinstance(value, str) and
                                 value.lstrip().startswith(("=", "+", "-", "@")) else value
                                 for key, value in row.items()})
        return self._send(
            200, output.getvalue(), "text/csv; charset=utf-8",
            {"Content-Disposition": f'attachment; filename="{filename}"'})

    def _error(self, code, message):
        self._send(code, {"error": message})

    def do_GET(self):
        try:
            return self._do_get()
        except (BrokenPipeError, ConnectionResetError):
            return
        except (KeyError, ValueError) as exc:
            return self._error(400, str(exc))
        except Exception:
            HTTP_LOGGER.exception("Unhandled GET error for %s", urlparse(self.path).path)
            try:
                return self._error(500, "Internal server error")
            except OSError:
                return

    def _do_get(self):
        if not auth_hook(self):
            return self._error(401, "Unauthorized")
        parsed = urlparse(self.path)
        path = parsed.path
        query = parse_qs(parsed.query)
        if not safe_origin(self):
            return self._error(403, "Use the direct local MiniFlow URL")
        protected_admin = (
            "/api/users", "/api/workspaces", "/api/audit",
        )
        if path in protected_admin and not authorize(self, {"OWNER", "ADMIN"}):
            return self._error(403, "Insufficient role")
        if path == "/":
            return self._send(200, HTML, "text/html; charset=utf-8")
        if path == "/api/state":
            view = query.get("view", [None])[0]
            state = ENGINE.state(view) if view else ENGINE.state()
            if "quality" in state:
                state["quality"] = public_quality_rows(state["quality"])
            return self._send(200, state)
        if path == "/api/alerts":
            return self._send(200, {
                "alerts": ENGINE.alerts(
                    query.get("severity", [None])[0],
                    query.get("type", [None])[0],
                    query.get("status", [None])[0])
            })
        if path == "/api/playbooks":
            playbooks = [p for p in ENGINE.state()["pipelines"]
                         if p["kind"] == "playbook"]
            return self._send(200, {"playbooks": playbooks})
        if path == "/api/runs":
            try:
                limit = int(query.get("limit", ["50"])[0])
                before_value = query.get("before_id", [None])[0]
                before_id = int(before_value) if before_value is not None else None
                runs = ENGINE.run_history(limit=limit, before_id=before_id)
            except ValueError as exc:
                return self._error(400, str(exc) or "Invalid run history query")
            return self._send(200, {"runs": runs})
        if path == "/api/blocked_ips":
            return self._send(200, {"blocked_ips": ENGINE.state("blocked")["blocked_ips"]})
        if path == "/api/tickets":
            return self._send(200, {"tickets": ENGINE.state("tickets")["tickets"]})
        if path == "/api/audit":
            return self._send(200, {"audit": ENGINE.state("events")["audit"]})
        if path == "/api/events":
            return self._send(200, {"events": ENGINE.state("events")["events"]})
        if path == "/api/feed/state":
            return self._send(200, ENGINE.feed_state())
        if path == "/api/streams":
            state = ENGINE.stream_state(query.get("pipeline", ["stream_cyber"])[0])
            if query.get("view") == ["dashboard"]:
                fields = ("state", "health", "run_id", "limit", "migration_blocked", "processed_count",
                          "failed_count", "throughput", "updated_at")
                state = {**{key: state[key] for key in fields}, "has_checkpoint": bool(state["offset"]),
                         "error": dashboard_error(state["error"])}
            return self._send(200, state)
        if path == "/api/health":
            database.fetch_one("SELECT 1 AS healthy")
            return self._send(200, {"status": "ok"})
        if path == "/api/pipelines":
            return self._send(200, {"pipelines": ENGINE.pipeline_states(),
                                    "templates": sorted(ENGINE.templates)})
        if path.startswith("/api/runs/") and path.endswith("/errors"):
            run_id = int(path.split("/")[3])
            rows = database.fetch_all("SELECT id,task,dataset_id,row_number,error,created_at "
                                      "FROM record_errors WHERE run_id=? ORDER BY id DESC LIMIT 200",
                                      (run_id,))
            if query.get("view") == ["dashboard"]:
                rows = [{"row_number": row["row_number"],
                         "error": dashboard_error(row["error"]) if DIAGNOSTIC_TEXT.search(row["error"] or "")
                         else row["error"]} for row in rows]
            return self._send(200, {"errors": rows})
        if path == "/api/contracts":
            return self._send(200, {"contracts": ENGINE.contracts()})
        if path == "/api/contracts/versions":
            contract_id = query.get("contract_id", [None])[0]
            return self._send(200, {"versions": ENGINE.contract_versions(contract_id)})
        if path == "/api/pools":
            return self._send(200, {"pools": ENGINE.resource_pools()})
        if path == "/api/workers":
            return self._send(200, ENGINE.worker_state())
        if path == "/api/users":
            return self._send(200, {"users": ENGINE.users()})
        if path == "/api/workspaces":
            return self._send(200, {"workspaces": ENGINE.workspaces()})
        if path == "/api/kafka":
            status = kafka_connector.configuration()
            if KAFKA_CONSUMER:
                status.update(KAFKA_CONSUMER.status())
            if query.get("view") == ["dashboard"]:
                summary = kafka_summary(status)
                summary.pop("last_error", None)
                return self._send(200, summary)
            return self._send(200, status)
        if path == "/api/kafka/dlq":
            rows = database.fetch_all(
                "SELECT * FROM kafka_dlq ORDER BY id DESC LIMIT 200")
            return self._send(200, {"dlq": rows})
        if path == "/api/kafka/events":
            limit = int(query.get("limit", ["100"])[0])
            if not 1 <= limit <= 200:
                return self._error(400, "Kafka event limit must be between 1 and 200")
            rows = database.fetch_all(
                "SELECT id,topic,partition_id,source_offset,event_id,event_timestamp,"
                "event_payload,processed_at FROM kafka_events "
                "ORDER BY id DESC LIMIT ?", (limit,))
            events = []
            for row in rows:
                row["event"] = json.loads(row.pop("event_payload"))
                events.append(row)
            return self._send(200, {"events": events})
        if path == "/api/quarantine":
            status = query.get("status", [None])[0]
            if query.get("view") == ["dashboard"]:
                sql = ("SELECT d.name AS dataset_name,q.run_id,q.row_number,q.resolution_status,q.validation_errors "
                       "FROM quarantine q LEFT JOIN datasets d ON d.id=q.dataset_id")
                if status:
                    sql += " WHERE q.resolution_status=?"
                rows = database.fetch_all(sql + " ORDER BY q.id DESC", (status,) if status else ())
                return self._send(200, {"quarantine": rows})
            return self._send(200, {"quarantine": ENGINE.quarantine(status)})
        if path == "/api/batch/pipelines":
            pipelines = [p for p in ENGINE.pipeline_states()
                         if p.get("kind") in ("batch",)]
            return self._send(200, {"pipelines": pipelines})
        if path == "/api/streaming/pipelines":
            pipelines = [p for p in ENGINE.pipeline_states()
                         if p.get("kind") == "stream"]
            return self._send(200, {"pipelines": pipelines})
        if path == "/api/streaming/datasets":
            datasets = [
                item for item in generic_data.list_datasets()
                if item["format"] == "csv"
                and item["status"] == "ready"
                and item["source_kind"] in ("upload", "sample")
                and alert_stream.replay_headers_compatible(item.get("headers") or [])
            ]
            return self._send(200, {
                "datasets": [public_dataset(item) for item in datasets]})
        if path == "/api/streaming/failed":
            rows = database.fetch_all(
                "SELECT id,run_id,task,row_number,error,payload,created_at "
                "FROM record_errors WHERE run_id IN "
                "(SELECT id FROM runs WHERE category='stream') "
                "ORDER BY id DESC LIMIT 200")
            return self._send(200, {"failed": rows})
        if path.startswith("/api/workflows/") and path.endswith("/versions"):
            name = path.split("/")[3]
            return self._send(200, {"versions": ENGINE.workflow_versions(name)})
        if path == "/api/lineage":
            return self._send(200, {"lineage": ENGINE.lineage()})
        if path == "/api/quality":
            return self._send(200, {
                "quality": public_quality_rows(ENGINE.quality_checks())})
        if path == "/api/metrics":
            return self._send(200, ENGINE.run_metrics())
        if path == "/api/registry":
            return self._send(200, {"registry": ENGINE.registry()})
        if path == "/api/runs/compare":
            a = int(query.get("a", ["0"])[0])
            b = int(query.get("b", ["0"])[0])
            first = ENGINE.run_detail(a)
            second = ENGINE.run_detail(b)
            if not first or not second:
                return self._error(404, "Run not found")
            comparison = {
                "a": {"id": a, "status": first["run"]["status"],
                      "duration": first["run"]["duration"],
                      "tasks": {t["task"]: t["status"] for t in first["tasks"]}},
                "b": {"id": b, "status": second["run"]["status"],
                      "duration": second["run"]["duration"],
                      "tasks": {t["task"]: t["status"] for t in second["tasks"]}},
            }
            return self._send(200, comparison)
        if path == "/api/config":
            upload_config = {"data_upload_max_bytes": upload_limit(),
                             "database_sources": sorted(generic_data.connectors.DATABASE_SOURCES)}
            if query.get("view") == ["data_import"]:
                return self._send(200, upload_config)
            return self._send(200, {**upload_config, "host": HOST, "port": PORT,
                                    "data_api_max_bytes": CONFIG.get("data_api_max_bytes"),
                                    "data_ingest_batch_size": CONFIG.get("data_ingest_batch_size"),
                                    "database_backend": "postgresql" if database.is_postgres() else "sqlite"})
        if path == "/api/datasets/summary":
            return self._send(200, generic_data.dashboard_summary())
        if path == "/api/sample-data":
            return self._send(200, {"samples": sample_demos.sample_catalog()})
        if path == "/api/datasets":
            return self._send(200, {
                "datasets": [public_dataset(item)
                             for item in generic_data.list_datasets()]})
        if path == "/api/dataset-tickets":
            tickets = database.fetch_all(
                "SELECT id,rule_id,dataset_id,event_id,title,status,created_at "
                "FROM dataset_tickets ORDER BY id DESC LIMIT 200")
            return self._send(200, {"tickets": tickets})
        if path.startswith("/api/datasets/"):
            parts = path.strip("/").split("/")
            if len(parts) >= 3:
                parts[2] = unquote(parts[2])
            if len(parts) == 4 and parts[3] == "records":
                dataset = generic_data.get_dataset(parts[2])
                if not dataset:
                    return self._error(404, "Dataset not found")
                limit = int(query.get("limit", ["50"])[0])
                return self._send(200, {
                    "records": generic_data.dataset_records(parts[2], limit)})
            if len(parts) == 4 and parts[3] == "history":
                if not generic_data.get_dataset(parts[2]):
                    return self._error(404, "Dataset not found")
                return self._send(200, {"ingestions": generic_data.ingestion_history(parts[2])})
            if len(parts) == 4 and parts[3] == "rules":
                return self._send(200, {
                    "rules": generic_data.list_rules(parts[2])})
            if len(parts) == 3:
                dataset = generic_data.get_dataset(parts[2])
                if not dataset:
                    return self._error(404, "Dataset not found")
                with closing(generic_data.source_records(
                    dataset, timeout=int(CONFIG.get("data_api_timeout_seconds", 10)),
                    max_bytes=int(CONFIG.get("data_api_max_bytes", 10*1024*1024))
                )) as records:
                    preview = list(islice(records, 20))
                return self._send(200, {
                    "dataset": public_dataset(dataset), "preview": preview})
        if path == "/api/export/runs":
            return self._csv_export(
                ENGINE.state("history")["runs"], filename="miniflow-runs.csv")
        if path == "/api/logs":
            rows = database.fetch_all("SELECT run_id,task,ts,level,msg FROM logs ORDER BY id DESC LIMIT 200")
            if query.get("view") == ["dashboard"]:
                rows = dashboard_logs(rows)
            return self._send(200, {"logs": rows})
        if path == "/api/export/logs":
            rows = database.fetch_all("SELECT ts AS timestamp,run_id,task AS task_name,"
                                      "level,msg AS message FROM logs "
                                      "ORDER BY id DESC LIMIT 2000")
            return self._csv_export(
                rows,
                fieldnames=("timestamp", "run_id", "task_name", "level", "message"),
                filename="miniflow-task-logs.csv",
                utf8_bom=True)
        if path == "/metrics":
            metrics = ENGINE.run_metrics()
            lines = ["# HELP miniflow_runs_total Pipeline run count",
                     "# TYPE miniflow_runs_total gauge"]
            for item in metrics["pipelines"]:
                name = item["pipeline"].replace("-", "_")
                lines.append(f'miniflow_runs_total{{pipeline="{name}"}} {item["runs"]}')
                lines.append(
                    f'miniflow_success_rate{{pipeline="{name}"}} {item["success_rate"]}')
            lines.append(f'miniflow_retries_total {metrics["retries"]}')
            for status, value in metrics["records"].items():
                lines.append(f'miniflow_dataset_records{{status="{status}"}} {value}')
            for stream in metrics["streams"]:
                for offset in ("producer_offset", "consumer_offset"):
                    lines.append(f'miniflow_stream_{offset}{{stream="{stream["key"]}"}} {stream[offset]}')
            return self._send(200, "\n".join(lines) + "\n",
                              "text/plain; version=0.0.4")
        if path == "/mock/ip-reputation":
            ip = query.get("ip", ["0.0.0.0"])[0]
            import hashlib
            import random
            digest = int(hashlib.sha256(ip.encode()).hexdigest()[:8], 16)
            time.sleep((digest % 4) * 0.05)
            if digest % 17 == 0:
                return self._error(503, "SIMULATED reputation API failure")
            return self._send(200, {"ip": ip, "risk_score": digest % 101,
                                    "simulated": True})
        if path.startswith("/api/run/"):
            try:
                detail = ENGINE.run_detail(int(path.rsplit("/", 1)[1]))
            except ValueError:
                return self._error(400, "Invalid run id")
            if detail and query.get("view") == ["dashboard"]:
                detail = dashboard_run_detail(detail)
            return self._send(200 if detail else 404,
                              detail or {"error": "Run not found"})
        return self._error(404, "Not found")

    def do_POST(self):
        try:
            return self._do_post()
        except (BrokenPipeError, ConnectionResetError):
            return
        except Exception:
            HTTP_LOGGER.exception("Unhandled POST error for %s", urlparse(self.path).path)
            try:
                return self._error(500, "Internal server error")
            except OSError:
                return

    def _do_post(self):
        if not auth_hook(self):
            return self._error(401, "Unauthorized")
        path = urlparse(self.path).path
        if not safe_origin(self):
            return self._error(403, "Use the direct local MiniFlow URL")
        if path not in ("/api/auth/login", "/api/auth/logout"):
            admin_paths = {"/api/users", "/api/workspaces"}
            if path in admin_paths:
                allowed = {"OWNER", "ADMIN"}
            else:
                allowed = {"OWNER", "ADMIN", "EDITOR"}
            if not authorize(self, allowed):
                return self._error(403, "Insufficient role")
        if path == "/api/datasets/upload":
            return self._post_dataset_upload()
        try:
            length = int(self.headers.get("Content-Length") or 0)
            if length < 0 or length > 1024 * 1024:
                return self._error(413, "JSON request is too large")
            body_data = self.rfile.read(length)
            if len(body_data) != length:
                return self._error(400, "Incomplete request body")
            body = json.loads(body_data or b"{}")
            body = validate_json(body)
            if path == "/api/datasets/database":
                validate_json(body, ("name", "source"))
                dataset, preview = generic_data.create_database_dataset(body["name"], body["source"])
                return self._send(201, {"dataset": public_dataset(dataset), "preview": preview})
            if path == "/api/datasets/rest":
                validate_json(body, ("name", "url"))
                dataset, preview = generic_data.create_rest_dataset(
                    body["name"], body["url"],
                    timeout=int(CONFIG.get("data_api_timeout_seconds", 10)),
                    max_bytes=int(CONFIG.get("data_api_max_bytes", 10*1024*1024)))
                return self._send(201, {
                    "dataset": public_dataset(dataset), "preview": preview})
            if path == "/api/sample-data/import":
                validate_json(body, ("sample_id",))
                try:
                    dataset = sample_demos.ensure_sample_dataset(body["sample_id"])
                except ValueError as exc:
                    return self._error(400, str(exc))
                with closing(generic_data.source_records(dataset)) as records:
                    preview = list(islice(records, 20))
                return self._send(200, {
                    "dataset": public_dataset(dataset), "preview": preview})
            if path == "/api/sample-data/run":
                validate_json(body, ("mode",))
                mode = body["mode"]
                if mode == "customers_orders_etl":
                    pipeline, params = "sample_customers_orders_etl", {}
                elif mode == "products_orders_elt":
                    pipeline, params = "sample_products_orders_elt", {}
                elif mode == "quality":
                    pipeline, params = "sample_data_quality", {}
                elif mode in {"generic_ingest", "incremental"}:
                    sample_id = body.get("sample_id")
                    if not isinstance(sample_id, str):
                        return self._error(400, "Select a sample dataset")
                    try:
                        dataset = sample_demos.ensure_sample_dataset(sample_id)
                    except ValueError as exc:
                        return self._error(400, str(exc))
                    params = {"dataset_id": dataset["id"]}
                    if mode == "incremental":
                        if sample_id != "incremental_events":
                            return self._error(
                                400, "Incremental demo requires the incremental_events dataset")
                        params["incremental_field"] = body.get(
                            "incremental_field", "updated_at")
                    if "error_policy" in body:
                        params["error_policy"] = body["error_policy"]
                    if "quality" in body:
                        params["quality"] = body["quality"]
                    pipeline = "generic_ingest"
                elif mode == "csv_replay":
                    params = {
                        "source_id": "cybersecurity_attacks",
                        "limit": body.get("limit", 20),
                        "batch_size": body.get("batch_size", 2),
                        "interval": body.get("interval", 0.05),
                    }
                    pipeline = "stream_cyber"
                elif mode == "kafka_publish":
                    try:
                        config = kafka_connector.validate_configuration()
                        from tools.publish_sample_events import publish
                        limit = int(body.get("limit", 0))
                        if limit < 0:
                            return self._error(400, "Kafka publish limit cannot be negative")
                        count = publish(sample_demos.sample_path("streaming_events"),
                                        config["brokers"], config["topic"], limit)
                    except ValueError as exc:
                        return self._error(503, str(exc))
                    except (RuntimeError, TimeoutError) as exc:
                        return self._error(503, str(exc))
                    return self._send(200, {
                        "published": count, "topic": config["topic"],
                        "brokers": config["brokers"],
                    })
                else:
                    return self._error(400, "Unknown sample workflow mode")
                run_id = ENGINE.trigger(pipeline, params=params)
                return self._send(202, {"run_id": run_id, "pipeline": pipeline})
            if path.startswith("/api/datasets/"):
                parts = path.strip("/").split("/")
                if len(parts) >= 3:
                    parts[2] = unquote(parts[2])
                if len(parts) == 4 and parts[3] == "mapping":
                    validate_json(body, ("mapping",))
                    if "key_columns" in body:
                        dataset = generic_data.save_mapping(parts[2], body["mapping"], body["key_columns"])
                    else:
                        dataset = generic_data.save_mapping(parts[2], body["mapping"])
                    return self._send(200, {"dataset": public_dataset(dataset)})
                if len(parts) == 4 and parts[3] == "rules":
                    validate_json(body, ("field", "operator", "value", "action"))
                    rule = generic_data.add_rule(
                        parts[2], body["field"], body["operator"],
                        body["value"], body["action"])
                    return self._send(201, {"rule": rule})
                if len(parts) == 4 and parts[3] == "ingest":
                    if not generic_data.get_dataset(parts[2]):
                        return self._error(404, "Dataset not found")
                    active = ENGINE.active_run("generic_ingest")
                    if active:
                        return self._error(
                            409, "Ingestion run #"
                            f"{active['id']} is still running. Wait for it "
                            "to finish before starting another.")
                    try:
                        params = {**body, "dataset_id": parts[2]}
                        run_id = ENGINE.trigger("generic_ingest", params=params)
                    except MaxActiveRunsError:
                        active = ENGINE.active_run("generic_ingest")
                        if active:
                            message = (
                                f"Ingestion run #{active['id']} is still "
                                "running. Wait for it to finish before "
                                "starting another.")
                        else:
                            message = (
                                "A generic ingestion run is already active. "
                                "Wait for it to finish before starting another.")
                        return self._error(409, message)
                    return self._send(202, {"run_id": run_id})
            if path == "/api/alerts/simulate":
                try:
                    alert_id = simulate_attack()
                except FileNotFoundError as exc:
                    return self._error(503, str(exc))
                return self._send(200, {"alert_id": alert_id})
            if path in ("/api/feed/start", "/api/streams/start", "/api/streams/replay"):
                name = body.get("pipeline", "stream_cyber")
                pipeline = ENGINE.pipelines.get(name)
                if not pipeline or pipeline.kind != "stream":
                    return self._error(404, "Unknown stream pipeline")
                params = dict(validate_json(body.get("params", {})))
                if path == "/api/feed/start":
                    params.update(interval=body.get("interval", 0.5), alert_mode="all")
                mode = REPLAY if path == "/api/streams/replay" else CONTINUE
                if mode == REPLAY and body.get("confirm") is not True:
                    return self._error(400, "Explicit confirmation is required to replay from beginning")
                run_id = ENGINE.trigger(name, params=params, mode=mode)
                return self._send(202, {"ok": True, "run_id": run_id, "mode": mode})
            if path in ("/api/feed/stop", "/api/streams/stop"):
                state = ENGINE.stream_state(body.get("pipeline", "stream_cyber"))
                return self._send(200, {"ok": bool(state["run_id"] and ENGINE.stop(state["run_id"]))})
            if path in ("/api/streams/pause", "/api/streams/resume"):
                state = ENGINE.set_stream_paused(body.get("pipeline", "stream_cyber"),
                                                 path.endswith("/pause"))
                return self._send(200, state)
            if path == "/api/pipelines":
                validate_json(body, ("name", "template"))
                result = ENGINE.configure_pipeline(
                    body["name"], body["template"], validate_json(body.get("params", {})),
                    validate_json(body.get("tasks", {})))
                return self._send(200, result)
            if path == "/api/contracts":
                validate_json(body, ("task",))
                result = ENGINE.register_contract(
                    body["task"],
                    input_contract=body.get("input_contract"),
                    output_contract=body.get("output_contract"),
                    description=body.get("description", ""),
                    dataset=body.get("dataset"),
                    severity=body.get("severity", "FAILED"),
                    failure_policy=body.get("failure_policy", "FAIL"),
                    required_columns=body.get("required_columns"),
                    column_types=body.get("column_types"),
                    nullable=body.get("nullable"),
                    accepted_values=body.get("accepted_values"),
                    minimums=body.get("minimums"),
                    maximums=body.get("maximums"),
                    unique_columns=body.get("unique_columns"),
                    primary_keys=body.get("primary_keys"))
                return self._send(201, result)
            if path == "/api/pools":
                validate_json(body, ("name", "capacity"))
                return self._send(200, {"pools": ENGINE.create_pool(
                    body["name"], body["capacity"], body.get("description", ""))})
            if path.startswith("/api/pools/") and path.endswith("/delete"):
                name = path.split("/")[3]
                return self._send(200, ENGINE.delete_pool(name))
            if path == "/api/workers":
                validate_json(body, ("worker_id",))
                return self._send(201, ENGINE.register_worker(
                    body["worker_id"], body.get("hostname", "")))
            if path == "/api/workers/heartbeat":
                validate_json(body, ("worker_id",))
                return self._send(200, ENGINE.worker_heartbeat(body["worker_id"]))
            if path == "/api/auth/login":
                validate_json(body, ("username", "password"))
                try:
                    result = ENGINE.login(body["username"], body["password"])
                except ValueError as exc:
                    return self._error(401, str(exc))
                self._response_cookie = (
                    f"miniflow_session={result['token']}; HttpOnly; "
                    "SameSite=Strict; Path=/"
                )
                return self._send(200, result)
            if path == "/api/auth/logout":
                authorization = self.headers.get("Authorization", "")
                token = authorization[7:] if authorization.startswith("Bearer ") else ""
                if token:
                    ENGINE.logout(token)
                self._response_cookie = (
                    "miniflow_session=; HttpOnly; SameSite=Strict; "
                    "Path=/; Max-Age=0"
                )
                return self._send(200, {"ok": True})
            if path == "/api/users":
                validate_json(body, ("username", "password"))
                result = ENGINE.create_user(
                    body["username"], body["password"], body.get("role", "VIEWER"),
                    body.get("workspace_id"))
                return self._send(201, result)
            if path == "/api/workspaces":
                validate_json(body, ("name",))
                return self._send(201, ENGINE.create_workspace(body["name"]))
            if path == "/api/batch/start":
                validate_json(body, ("pipeline",))
                pipeline = ENGINE.pipelines.get(body["pipeline"])
                if not pipeline or pipeline.kind != "batch":
                    return self._error(404, "Unknown batch pipeline")
                run_id = ENGINE.trigger(body["pipeline"], params=validate_json(body.get("params", {})))
                return self._send(202, {"run_id": run_id})
            if path == "/api/batch/stop":
                validate_json(body, ("run_id",))
                return self._send(200, {"ok": ENGINE.stop(int(body["run_id"]))})
            if path == "/api/kafka/start":
                global KAFKA_CONSUMER
                if KAFKA_CONSUMER is None:
                    KAFKA_CONSUMER = kafka_connector.KafkaConsumerRunner()
                return self._send(202, KAFKA_CONSUMER.start())
            if path == "/api/kafka/stop":
                if KAFKA_CONSUMER is None:
                    return self._send(200, {"running": False})
                return self._send(200, KAFKA_CONSUMER.stop())
            if path.startswith("/api/quarantine/") and path.endswith("/resolve"):
                quarantine_id = int(path.split("/")[3])
                status = body.get("status", "resolved")
                return self._send(200, ENGINE.resolve_quarantine(quarantine_id, status))
            if path == "/api/playbooks/run":
                validate_json(body, ("name", "alert_id"))
                run_id = ENGINE.run_playbook(
                    body["name"], int(body["alert_id"]), trigger="manual",
                    threshold=float(body.get("threshold", 60)))
                return self._send(200, {"run_id": run_id})
            if path == "/api/playbooks/stop":
                validate_json(body, ("name",))
                return self._send(200, ENGINE.stop_playbook(body["name"]))
            if path == "/api/playbooks/automation":
                validate_json(body, ("name", "paused"))
                return self._send(200, ENGINE.set_playbook_auto_paused(body["name"], body["paused"]))
            if path.startswith("/api/alerts/") and path.endswith("/ignore"):
                alert_id = int(path.split("/")[3])
                ENGINE.set_alert_status(alert_id, "ignored")
                return self._send(200, {"ok": True})
            if path.startswith("/api/alerts/") and path.endswith("/resolve"):
                alert_id = int(path.split("/")[3])
                ENGINE.set_alert_status(alert_id, "resolved")
                return self._send(200, {"ok": True})
            if path == "/api/stop":
                validate_json(body, ("run_id",))
                return self._send(200, {"ok": ENGINE.stop(int(body["run_id"]))})
            if path == "/api/schedule":
                validate_json(body, ("pipeline", "enabled"))
                ENGINE.set_schedule(body["pipeline"], body["enabled"],
                                    body.get("every_s"), body.get("cron"),
                                    body.get("paused"), body.get("catchup"),
                                    body.get("timezone"), body.get("start_date"),
                                    body.get("end_date"))
                return self._send(200, {"ok": True})
            if path in ("/api/runs/rerun", "/api/runs/resume"):
                validate_json(body, ("run_id",))
                try:
                    result = ENGINE.retry_execution(int(body["run_id"]), resume=path.endswith("/resume"))
                except KeyError:
                    return self._error(404, "Run or pipeline not found")
                return self._send(202, result)
            if path == "/api/chaos":
                validate_json(body, ("pipeline", "task"))
                if not hasattr(ENGINE, "chaos"):
                    ENGINE.chaos = {}
                ENGINE.chaos[(body["pipeline"], body["task"])] = {
                    "fail_once": bool(body.get("fail_once", True)),
                    "timeout": bool(body.get("timeout", False)),
                }
                ENGINE.audit("manual", "chaos_enabled", "pipeline",
                             body["pipeline"], json.dumps(ENGINE.chaos[
                                 (body["pipeline"], body["task"])]))
                return self._send(200, {"ok": True})
            if path == "/api/trigger":
                validate_json(body, ("pipeline",))
                if "params" in body:
                    validate_json(body["params"])
                pipeline = ENGINE.pipelines[body["pipeline"]]
                mode = CONTINUE if pipeline.kind == "stream" else None
                run_id = ENGINE.trigger(pipeline.name, params=body.get("params"), mode=mode)
                return self._send(200, {"run_id": run_id,
                                        "mode": mode or "new_run"})
            return self._error(404, "Not found")
        except MaxActiveRunsError:
            return self._error(409, "An execution is already active")
        except RecoveryConflictError as exc:
            return self._error(409, str(exc))
        except (KeyError, TypeError, ValueError, RuntimeError, OverflowError) as exc:
            return self._error(400, str(exc))

    def _post_dataset_upload(self):
        try:
            max_bytes = upload_limit()
            filename = parse_qs(urlparse(self.path).query).get(
                "filename", [None])[0]
            if filename:
                return self._post_raw_dataset_upload(filename, max_bytes)

            legacy_max_bytes = min(max_bytes, 10 * 1024 * 1024)
            length = int(self.headers.get("Content-Length") or 0)
            if length <= 0 or length > legacy_max_bytes + 1024 * 1024:
                return self._error(413, "Upload is empty or exceeds the size limit")
            content_type = self.headers.get("Content-Type", "")
            if not content_type.lower().startswith("multipart/form-data;"):
                return self._error(415, "Upload must use multipart/form-data")
            raw = self.rfile.read(length)
            if len(raw) != length:
                return self._error(400, "Incomplete upload body")
            message = BytesParser(policy=policy.default).parsebytes(
                b"Content-Type: " + content_type.encode("ascii", "strict")
                + b"\r\nMIME-Version: 1.0\r\n\r\n" + raw)
            if not message.is_multipart():
                return self._error(400, "Invalid multipart upload")
            upload = None
            for part in message.iter_parts():
                if (part.get_content_disposition() == "form-data"
                        and part.get_param(
                            "name", header="content-disposition") == "file"):
                    upload = part
                    break
            if upload is None or not upload.get_filename():
                return self._error(400, "A file field named 'file' is required")
            filename = upload.get_filename()
            extension = Path(filename.replace("\\", "/")).suffix.lower()
            if extension not in (".csv", ".json"):
                return self._error(415, "Only .csv and .json files are supported")
            content = upload.get_payload(decode=True) or b""
            if not content or len(content) > legacy_max_bytes:
                return self._error(413, "File is empty or exceeds the size limit")
            dataset, preview = generic_data.create_uploaded_dataset(
                filename, content, extension[1:])
            return self._send(201, {
                "dataset": public_dataset(dataset), "preview": preview})
        except (UnicodeError, ValueError, KeyError) as exc:
            return self._error(400, str(exc))

    def _post_raw_dataset_upload(self, filename, max_bytes):
        raw_length = self.headers.get("Content-Length")
        if raw_length is None:
            return self._error(411, "Content-Length is required for streamed upload")
        try:
            length = int(raw_length)
        except ValueError:
            return self._error(400, "Invalid Content-Length")
        if length <= 0:
            return self._error(400, "Uploaded file is empty")
        if max_bytes and length > max_bytes:
            return self._error(413, f"Upload exceeds the configured {max_bytes}-byte limit")
        try:
            file_format = Path(filename.replace("\\", "/")).suffix.lower().lstrip(".")
            dataset, preview = generic_data.create_uploaded_dataset_from_stream(
                filename, self.rfile, length, file_format, max_bytes)
            return self._send(201, {
                "dataset": public_dataset(dataset), "preview": preview})
        except ValueError as exc:
            return self._error(400, str(exc))
        except OSError:
            HTTP_LOGGER.exception("Dataset upload could not be stored")
            return self._error(507, "Insufficient disk space for dataset upload")


def main():
    global ENGINE
    if HOST not in {"127.0.0.1", "localhost"}:
        print("MiniFlow requires SOAR_HOST=127.0.0.1 or localhost.", file=sys.stderr)
        return 2

    def interrupt(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupt)
    if hasattr(signal, "SIGBREAK"):
        signal.signal(signal.SIGBREAK, interrupt)
    try:
        database.wait_for_database()
        with database.runtime_lock(), ThreadingHTTPServer((HOST, PORT), Handler) as httpd:
            ENGINE = Engine(PIPELINES)
            dispatcher = threading.Thread(target=auto_dispatch_loop, daemon=True)
            dispatcher.start()
            print(f"SOAR mini started: http://{HOST}:{httpd.server_port}", flush=True)
            try:
                httpd.serve_forever()
            finally:
                ENGINE.shutdown()
                dispatcher.join(2)
    except KeyboardInterrupt:
        return 0
    except (RuntimeError, OSError) as exc:
        print(f"MiniFlow could not start: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
