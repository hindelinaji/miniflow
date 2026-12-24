"""
MiniFlow orchestration engine reused by SOAR mini.
Runs, tasks, retries, timeout, stop, scheduler, logs, events, and crash recovery.
"""
import json
import multiprocessing
import sys
import threading
import time
import traceback
import logging
import math
import os
import re
from dataclasses import replace
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from logging.handlers import RotatingFileHandler
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
import hashlib
import secrets
import hmac
from hashlib import pbkdf2_hmac
from pathlib import Path
from queue import Empty

import db as database
from pipelines import estimate_risk_score, validate_pipeline_registry
from pipelines.streaming.runner import replay_path
from quality import validate_spec
from streaming import replay_source_signature, validate_replay_source
from stream_progress import (CONTINUE, FULL_RERUN, REPLAY, RESUME, checkpoint_key,
                             read_progress, require_usable, reset_for_replay, stream_health)

MP = multiprocessing.get_context("spawn")
LOG_DIR = Path(__file__).parent / "logs"
ACTIVE = "('queued','running','paused','stopping')"
ALERT_PLAYBOOK = ("CASE WHEN LOWER(attack_type) LIKE ? THEN 'respond_ddos' "
                  "WHEN LOWER(attack_type) LIKE ? THEN 'respond_malware' ELSE 'respond_intrusion' END")
ALERT_PLAYBOOK_PATTERNS = ("%ddos%", "%malware%")


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def sql(query, args=(), fetch=None):
    if (database.is_postgres()
            and re.match(r"\s*INSERT\s+INTO\s+(runs|task_runs)\b", query, re.I)
            and not re.search(r"\bRETURNING\b", query, re.I)):
        query = query.rstrip().rstrip(";") + " RETURNING id"
    con = database.connection()
    try:
        cur = con.execute(query, args)
        con.commit()
        if fetch == "all":
            return [dict(r) for r in cur.fetchall()]
        if fetch == "one":
            r = cur.fetchone()
            return dict(r) if r else None
        return cur.lastrowid
    finally:
        con.close()


def init_db():
    database.initialize_schema()
    with database.transaction(immediate=True) as con:
        database.lock_key(con, "miniflow:init")
        con.execute("UPDATE alerts SET status='new' WHERE status IS NULL")
        con.execute("UPDATE alerts SET status='resolved',source='legacy_stream' "
                    "WHERE event_id IS NOT NULL AND status='new' AND source IS NULL")
        for name, condition in (("pipeline_failure_streak", "failed_runs>=3"),
                                ("stream_silence", "max(15 seconds, 3 * stream interval)")):
            con.execute("INSERT INTO alert_rules(name,enabled,condition) "
                        "SELECT ?,1,? WHERE NOT EXISTS "
                        "(SELECT 1 FROM alert_rules WHERE name=?)", (name, condition, name))
        con.execute("UPDATE alert_rules SET condition=? WHERE name='stream_silence' "
                    "AND condition='no_event_seconds>=60'", ("max(15 seconds, 3 * stream interval)",))


def _child(fn, ctx, q, ready=None):
    def log(msg, level="INFO"):
        q.put(("log", level, str(msg)))
    ctx["log"] = log
    if ready is not None:
        ready.set()
    try:
        result = fn(ctx)
        q.put(("result", result))
    except BaseException as exc:
        q.put(("log", "ERROR", traceback.format_exc()))
        q.put(("error", f"{type(exc).__name__}: {exc}"))
        sys.exit(1)


class MaxActiveRunsError(RuntimeError):
    def __init__(self, pipeline):
        self.pipeline = pipeline
        super().__init__(f"max_active_runs reached for {pipeline}")


class RecoveryConflictError(ValueError):
    pass


class Engine:
    def __init__(self, pipelines, start_scheduler=True):
        self.templates = dict(validate_pipeline_registry(pipelines))
        self.pipelines = dict(self.templates)
        self.stops = {}
        self.chaos = {}
        self._trigger_lock = threading.RLock()
        self._shutdown = threading.Event()
        self._run_threads = {}
        pool_limits = {}
        for pipeline in self.pipelines.values():
            for pool_name, limit in (pipeline.pool_limits or {}).items():
                existing = pool_limits.setdefault(pool_name, limit)
                if existing != limit:
                    raise ValueError(
                        f"Conflicting concurrency limits for pool {pool_name}")
        self.pool_limits = pool_limits
        self.pool_semaphores = {
            name: threading.BoundedSemaphore(limit)
            for name, limit in pool_limits.items()
        }
        self.logger = logging.getLogger("soar_mini")
        self.logger.setLevel(logging.INFO)
        log_dir = Path(os.environ.get("MINIFLOW_LOG_DIR", LOG_DIR))
        log_dir.mkdir(parents=True, exist_ok=True)
        logfile = str((log_dir / "soar-mini.log").resolve())
        if not any(getattr(handler, "baseFilename", None) == logfile
                   for handler in self.logger.handlers):
            handler = RotatingFileHandler(
                logfile, maxBytes=2*1024*1024, backupCount=5, encoding="utf-8", delay=True)
            handler.setFormatter(logging.Formatter(
                "%(asctime)s %(levelname)s %(message)s"))
            self.logger.addHandler(handler)
        init_db()
        self.pipeline_templates = {}
        for row in database.fetch_all("SELECT name,template,defaults,task_options FROM pipeline_configs"):
            base = self.templates.get(row["template"])
            if base is None:
                continue
            self.pipeline_templates[row["name"]] = base.name
            self.pipelines[row["name"]] = self._configured_pipeline(
                base, row["name"], json.loads(row["defaults"]), json.loads(row["task_options"]))
        for pipeline in self.pipelines.values():
            with database.transaction() as con:
                self._register(con, pipeline)
        restart = self._recover_interrupted()
        if start_scheduler:
            for run_id in restart:
                try:
                    self.retry_execution(run_id, resume=True)
                except (ValueError, RuntimeError) as exc:
                    self.logger.warning("Could not auto-resume run %s: %s", run_id, exc)
            threading.Thread(target=self._scheduler, daemon=True).start()

    def _register(self, con, pipeline):
        name = pipeline.name
        con.execute("INSERT INTO schedules(pipeline,enabled,every_s,last_run) "
                    "VALUES (?,0,?,0) ON CONFLICT DO NOTHING", (name, pipeline.every_s))
        con.execute("INSERT INTO schedule_config(pipeline,cron,catchup) "
                    "VALUES (?,?,0) ON CONFLICT DO NOTHING", (name, pipeline.schedule_cron or ""))
        definition = json.dumps({
            "description": pipeline.description,
            "kind": pipeline.kind,
            "tasks": [{
                "name": task.name,
                "depends_on": task.depends_on,
                "trigger_rule": task.trigger_rule,
                "retries": task.retries,
                "retry_delay": task.retry_delay,
                "timeout": task.timeout,
                "pool": task.pool,
                "priority": task.priority,
            } for task in pipeline.tasks],
            "params": pipeline.params or {},
            "max_parallel_tasks": pipeline.max_parallel_tasks,
            "pool_limits": pipeline.pool_limits or {},
        }, sort_keys=True, allow_nan=False)
        existing = con.execute(
            "SELECT definition,version FROM workflow_versions "
            "WHERE pipeline=? ORDER BY version DESC LIMIT 1",
            (name,)).fetchone()
        if existing is None:
            version = 1
            con.execute(
                "INSERT INTO workflow_versions "
                "(pipeline,version,definition,change_description,changed_by,created_at)"
                " VALUES (?,?,?,?,?,?)",
                (name, version, definition, "Initial registered version", "system", now()))
        else:
            if existing[0] == definition:
                version = int(existing[1])
            else:
                version = int(existing[1]) + 1
                con.execute(
                    "INSERT INTO workflow_versions "
                    "(pipeline,version,definition,change_description,changed_by,created_at)"
                    " VALUES (?,?,?,?,?,?)",
                    (name, version, definition, "Workflow definition updated", "system", now()))
        con.execute("INSERT INTO pipeline_registry "
                    "(name,version,description,kind,last_modified,task_count) VALUES (?,?,?,?,?,?) "
                    "ON CONFLICT(name) DO UPDATE SET version=excluded.version,"
                    "description=excluded.description,kind=excluded.kind,"
                    "last_modified=excluded.last_modified,task_count=excluded.task_count",
                    (name, str(version), pipeline.description, pipeline.kind, now(), len(pipeline.tasks)))

    def _configured_pipeline(self, base, name, defaults, task_options):
        specs = {key: dict(spec) for key, spec in (base.params or {}).items()}
        extras = sorted(set(defaults) - set(specs))
        if extras:
            raise ValueError("Unsupported template parameters: " + ", ".join(extras))
        for key, value in defaults.items():
            specs[key]["default"] = value
        changes = {}
        for task_name, options in task_options.items():
            if (task_name not in {task.name for task in base.tasks} or
                    not isinstance(options, dict) or set(options) - {"retries", "timeout", "priority"}):
                raise ValueError("Task overrides accept retries, timeout, and priority for template tasks")
            changes[task_name] = options
        configured = replace(base, name=name, params=specs,
                             tasks=[replace(task, **changes.get(task.name, {})) for task in base.tasks])
        validate_pipeline_registry({name: configured})
        self.validate_params(configured, defaults, require_all=False)
        return configured

    def configure_pipeline(self, name, template, defaults, task_options=None):
        if not isinstance(name, str) or not re.fullmatch(r"[a-z][a-z0-9_]{1,59}", name):
            raise ValueError("Use 2?60 lowercase letters, digits, or underscores for pipeline names")
        if name in self.templates:
            raise ValueError("Built-in pipelines are configured through run parameters")
        if template not in self.templates:
            raise ValueError("Unknown pipeline template")
        task_options = task_options or {}
        pipeline = self._configured_pipeline(self.templates[template], name, defaults, task_options)
        with self._trigger_lock:
            previous = self.pipeline_templates.get(name)
            if previous is not None and previous != template:
                raise ValueError("Keep the same template when updating a pipeline")
            if self.active_run(name):
                raise ValueError("Stop this pipeline's active run before updating it")
            with database.transaction(immediate=True) as con:
                database.lock_key(con, f"miniflow:pipeline:{name}")
                con.execute("INSERT INTO pipeline_configs(name,template,defaults,created_at,task_options) "
                            "VALUES (?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                            "defaults=excluded.defaults,task_options=excluded.task_options",
                            (name, template, json.dumps(defaults, allow_nan=False), now(),
                             json.dumps(task_options, allow_nan=False)))
                self._register(con, pipeline)
            self.pipeline_templates[name] = template
            self.pipelines[name] = pipeline
        return {"name": name, "kind": pipeline.kind, "template": template}

    def _recover_interrupted(self):
        restart = []
        for run in sql(f"SELECT id,pipeline,params,status FROM runs WHERE status IN {ACTIVE}",
                       fetch="all"):
            try:
                params = json.loads(run["params"] or "{}")
            except (TypeError, ValueError):
                params = {}
            if not isinstance(params, dict):
                params = {}
            status = "stopped" if run["status"] == "stopping" else "failed"
            self._finish(run["id"], run["pipeline"], params, status,
                         "Interrupted by server shutdown", interrupted=status == "failed")
            self.event("run_recovered", run["pipeline"], run["id"],
                       f"Interrupted run marked {status}")
            pipeline = self.pipelines.get(run["pipeline"])
            if (pipeline and pipeline.kind == "stream" and run["status"] in ("queued", "running")
                    and params.get("auto_restart") and not params.get("limit")):
                restart.append(run["id"])
        sql("UPDATE alerts SET status='response_failed' WHERE status='in_progress' "
            f"AND NOT EXISTS (SELECT 1 FROM runs WHERE runs.id=alerts.playbook_run_id "
            f"AND runs.status IN {ACTIVE})")
        return restart

    def audit(self, actor, action, entity, entity_id="", details=""):
        sql("INSERT INTO audit(ts,actor,action,entity,entity_id,details) VALUES (?,?,?,?,?,?)",
            (now(), actor, action, entity, str(entity_id), details))

    def event(self, kind, pipeline, run_id, msg):
        sql("INSERT INTO events(ts,kind,pipeline,run_id,msg) VALUES (?,?,?,?,?)",
            (now(), kind, pipeline, run_id, msg))
        self.audit("system", kind, "pipeline", run_id or "", msg)

    def log(self, run_id, task, level, msg):
        sql("INSERT INTO logs(run_id,task,ts,level,msg) VALUES (?,?,?,?,?)",
            (run_id, task, now(), level, msg))
        record = {"timestamp": now(), "run_id": run_id, "task": task,
                  "level": level, "component": "worker", "message": msg}
        getattr(self.logger, level.lower(), self.logger.info)(
            "%s", json.dumps(record, ensure_ascii=False))

    def active_run(self, name):
        return sql(f"SELECT id,status FROM runs WHERE pipeline=? "
                   f"AND status IN {ACTIVE} ORDER BY id DESC LIMIT 1",
                   (name,), "one")

    def trigger(self, name, trigger="manual", params=None, *, mode=None, source_run_id=None):
        if name not in self.pipelines:
            raise KeyError(name)
        pipeline = self.pipelines[name]
        validate_pipeline_registry({name: pipeline})
        params = self.validate_params(pipeline, {} if params is None else params)
        if "dataset_id" in params:
            dataset_spec = pipeline.params["dataset_id"]
            from generic_data import get_dataset
            dataset = get_dataset(params["dataset_id"])
            if not dataset:
                raise ValueError("Dataset not found")
            formats = dataset_spec.get("formats")
            if formats and (dataset["format"] not in formats or
                            dataset["source_kind"] not in ("upload", "sample")):
                raise ValueError("This workflow requires an uploaded or sample CSV dataset")
            missing = set(dataset_spec.get("required_columns", ())) - set(dataset["headers"])
            if missing:
                raise ValueError("Dataset is missing required columns: " + ", ".join(sorted(missing)))
        signature = None
        if mode in (CONTINUE, REPLAY, RESUME):
            if pipeline.kind != "stream":
                raise ValueError("Checkpoint recovery applies only to streams")
            source = replay_path(params)
            try:
                validate_replay_source(source)
                if mode != REPLAY:
                    signature = replay_source_signature(source)
            except OSError as exc:
                raise RecoveryConflictError("Replay CSV is unavailable. Check the selected dataset or DATASET_PATH.") from exc
        if trigger == "rerun" and source_run_id is not None:
            params["rerun_of"] = source_run_id
        with self._trigger_lock:
            if self._shutdown.is_set():
                raise RuntimeError("The engine is shutting down")
            with database.transaction(immediate=True) as con:
                base = self.pipeline_templates.get(name, name)
                shared = pipeline.kind != "stream"
                scope = pipeline.concurrency_group or (base if shared else name)
                database.lock_key(con, f"miniflow:pipeline:{scope}")
                if trigger == "alert" and pipeline.kind == "playbook" and con.execute(
                        "SELECT 1 FROM playbook_dispatch_pauses WHERE pipeline=?", (name,)).fetchone():
                    raise ValueError("Automatic runs are paused for this playbook")
                family = [scope]
                if pipeline.concurrency_group:
                    family = [p.name for p in self.pipelines.values()
                              if p.concurrency_group == scope]
                elif shared:
                    family.extend(n for n, template in self.pipeline_templates.items()
                                  if template == scope)
                marks = ",".join("?" for _ in family)
                active = con.execute(f"SELECT COUNT(*) FROM runs WHERE pipeline IN ({marks}) "
                                     f"AND status IN {ACTIVE}", family).fetchone()[0]
                if active >= pipeline.max_active_runs:
                    raise MaxActiveRunsError(name)
                progress = None
                if pipeline.kind == "stream":
                    mode = mode or CONTINUE
                    key = checkpoint_key(name)
                    progress = reset_for_replay(con, key) if mode == REPLAY else read_progress(con, key)
                    require_usable(progress, signature)
                    if mode == RESUME:
                        params = self._resume_params(con, name, source_run_id, params, progress)
                registry_row = con.execute(
                    "SELECT version FROM pipeline_registry WHERE name=?", (name,)).fetchone()
                workflow_version = int(registry_row[0]) if registry_row else None
                run_id = con.execute(
                    "INSERT INTO runs(pipeline,status,trigger,params,started,category,recovery_mode,"
                    "source_run_id,start_offset,stream_generation,workflow_version) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?) RETURNING id",
                    (name, "queued", trigger, json.dumps(params, allow_nan=False), now(),
                     pipeline.kind, mode, source_run_id, progress["producer_offset"] if progress else None,
                     progress["generation"] if progress else None, workflow_version)
                ).fetchone()[0]
                if pipeline.kind == "playbook":
                    alert_id = params["alert_id"]
                    where = "status='new'" if trigger == "alert" else "status<>'in_progress'"
                    claimed = con.execute(
                        f"UPDATE alerts SET status='in_progress',playbook_run_id=? "
                        f"WHERE id=? AND {where}", (run_id, alert_id))
                    if claimed.rowcount != 1:
                        raise ValueError("Alert is missing or already claimed")
            stop = threading.Event()
            self.stops[run_id] = stop
            worker = threading.Thread(target=self._execute,
                                      args=(run_id, pipeline, params, stop), daemon=True)
            self._run_threads[run_id] = worker
            worker.start()
        return run_id

    def retry_execution(self, run_id, *, resume=False):
        run = database.fetch_one("SELECT id,pipeline,status,params FROM runs WHERE id=?", (run_id,))
        if run is None:
            raise KeyError("Run not found")
        if run["status"] not in ("success", "failed", "stopped"):
            raise RecoveryConflictError("Wait for the original run to finish")
        pipeline = self.pipelines[run["pipeline"]]
        kind = pipeline.kind
        if resume and kind != "stream":
            raise RecoveryConflictError("This workflow can only be rerun from the beginning")
        # Old runs may contain ignored keys or engine-generated rerun metadata.
        params = {key: value for key, value in json.loads(run["params"] or "{}").items()
                  if key in (pipeline.params or {})}
        if resume:
            mode = RESUME
        else:
            mode = CONTINUE if kind == "stream" else FULL_RERUN
        result = self.trigger(run["pipeline"], trigger="resume" if resume else "rerun",
                              params=params, mode=mode, source_run_id=run_id)
        return {"run_id": result, "mode": mode}

    @staticmethod
    def _resume_params(con, pipeline, source_run_id, params, progress):
        previous = con.execute("SELECT id,status,interrupted,start_offset,stream_generation "
                               "FROM runs WHERE pipeline=? ORDER BY id DESC LIMIT 1",
                               (pipeline,)).fetchone()
        if (not previous or previous["id"] != source_run_id or previous["status"] != "failed"
                or not previous["interrupted"]):
            raise RecoveryConflictError("Resume requires the latest interrupted stream run")
        if previous["stream_generation"] not in (None, progress["generation"]):
            raise RecoveryConflictError("Replay has replaced this run's checkpoint")
        if not params["limit"]:
            return params
        start = previous["start_offset"]
        if start is None or progress["producer_offset"] < start:
            raise RecoveryConflictError("This run has no reliable starting offset")
        remaining = params["limit"] - (progress["producer_offset"] - start)
        if remaining <= 0:
            raise RecoveryConflictError("This run already committed its record limit")
        return {**params, "limit": remaining}

    def validate_params(self, pipeline, params, require_all=True):
        if not isinstance(params, dict):
            raise ValueError("Parameters must be an object")
        specs = pipeline.params or {}
        unknown = sorted(params.keys() - specs.keys())
        if unknown:
            raise ValueError("Unknown parameters: " + ", ".join(unknown))
        validated = dict(params)
        for key, spec in specs.items():
            if key not in validated:
                if "default" in spec:
                    validated[key] = spec["default"]
                elif require_all and spec.get("required"):
                    raise ValueError(f"Missing parameter: {key}")
            if key in validated:
                value = validated[key]
                kind = spec.get("type")
                if kind == "int":
                    if isinstance(value, bool) or isinstance(value, float) and not value.is_integer():
                        raise ValueError(f"{key} must be int")
                    value = int(value)
                elif kind == "float":
                    value = float(value)
                    if not math.isfinite(value):
                        raise ValueError(f"{key} must be finite")
                elif kind == "str":
                    if not isinstance(value, str):
                        raise ValueError(f"{key} must be str")
                elif kind == "bool" and type(value) is not bool:
                    raise ValueError(f"{key} must be true or false")
                elif kind == "object" and not isinstance(value, dict):
                    raise ValueError(f"{key} must be an object")
                elif kind == "str_or_list" and not (
                        isinstance(value, str) or isinstance(value, list) and
                        all(isinstance(item, str) for item in value)):
                    raise ValueError(f"{key} must be a string or a list of strings")
                if "range" in spec and not spec["range"][0] <= value <= spec["range"][1]:
                    raise ValueError(f"{key} outside allowed range")
                if "allowed" in spec and value not in spec["allowed"]:
                    raise ValueError(f"{key} must be one of {spec['allowed']}")
                validated[key] = value
        if "quality" in validated:
            validate_spec(validated["quality"])
        return validated

    def stop(self, run_id):
        stop = self.stops.get(run_id)
        if not stop:
            return False
        changed = database.execute(f"UPDATE runs SET status='stopping' WHERE id=? "
                                   f"AND status IN {ACTIVE}", (run_id,))
        if not changed["rowcount"]:
            return False
        stop.set()
        run = sql("SELECT pipeline FROM runs WHERE id=?", (run_id,), "one")
        self.event("stop_signal", run["pipeline"], run_id, "Stop signal sent")
        return True

    def shutdown(self, timeout=12):
        with self._trigger_lock:
            self._shutdown.set()
            threads = list(self._run_threads.items())
        for run_id, _ in threads:
            self.stop(run_id)
        deadline = time.monotonic() + timeout
        for _, worker in threads:
            worker.join(max(0, deadline - time.monotonic()))

    def set_schedule(self, name, enabled, every_s=None, cron=None, paused=None,
                     catchup=None, timezone_name=None, start_date=None, end_date=None):
        if name not in self.pipelines:
            raise ValueError("Unknown pipeline")
        if type(enabled) is not bool or paused is not None and type(paused) is not bool:
            raise ValueError("enabled and paused must be booleans")
        if catchup is not None and type(catchup) is not bool:
            raise ValueError("catchup must be a boolean")
        if catchup:
            raise ValueError("Schedule catchup is unavailable")
        if start_date is not None or end_date is not None:
            raise ValueError("Schedule start and end dates are unavailable")
        if timezone_name is not None:
            try:
                ZoneInfo(timezone_name)
            except (ZoneInfoNotFoundError, ValueError) as exc:
                raise ValueError("Unknown schedule timezone") from exc
        if every_s is not None and (type(every_s) is not int or every_s < 0):
            raise ValueError("Interval must be a nonnegative integer")
        if cron:
            self._cron_fields(cron)
        if enabled:
            self.validate_params(self.pipelines[name], {})
        with database.transaction(immediate=True) as con:
            con.execute("UPDATE schedules SET every_s=COALESCE(?,every_s),enabled=?,last_run=? "
                        "WHERE pipeline=?", (every_s, int(enabled), time.time(), name))
            con.execute("UPDATE schedule_config SET cron=COALESCE(?,cron),paused=COALESCE(?,paused),"
                        "catchup=COALESCE(?,catchup),timezone=COALESCE(?,timezone)"
                        " WHERE pipeline=?",
                        (cron, None if paused is None else int(paused),
                         None if catchup is None else int(catchup),
                         timezone_name, name))
        self.audit("manual", "schedule_update", "pipeline", name,
                   f"enabled={enabled}, every_s={every_s}")

    @staticmethod
    def _cron_fields(expression):
        bounds = ((0, 59), (0, 23), (1, 31), (1, 12), (0, 7))
        parts = expression.split() if isinstance(expression, str) else []
        if len(parts) != len(bounds):
            raise ValueError("Cron needs five fields")
        fields = []
        for field, (minimum, maximum) in zip(parts, bounds):
            allowed = set()
            for part in field.split(","):
                base, separator, step_text = part.partition("/")
                try:
                    step = int(step_text) if separator else 1
                    if base == "*":
                        start, end = minimum, maximum
                    elif "-" in base:
                        start, end = map(int, base.split("-"))
                    else:
                        start = int(base)
                        end = maximum if separator else start
                    if step < 1 or not minimum <= start <= end <= maximum:
                        raise ValueError
                except ValueError as exc:
                    raise ValueError("Invalid cron field") from exc
                allowed.update(range(start, end + 1, step))
            fields.append(allowed)
        if 7 in fields[4]:
            fields[4].add(0)
        return fields

    @classmethod
    def cron_matches(cls, expression, now_dt=None):
        try:
            minute, hour, day, month, weekday = cls._cron_fields(expression)
        except ValueError:
            return False
        now_dt = now_dt or datetime.now(timezone.utc)
        dom_match = now_dt.day in day
        dow_match = (now_dt.weekday() + 1) % 7 in weekday
        day_field, weekday_field = expression.split()[2::2]
        date_match = (dom_match or dow_match if
                      day_field != "*" and weekday_field != "*" else dom_match and dow_match)
        return now_dt.minute in minute and now_dt.hour in hour and now_dt.month in month and date_match

    def _scheduler(self):
        while not self._shutdown.wait(1):
            try:
                self._schedule_due()
            except Exception:
                self.logger.exception("Scheduler poll failed")

    def _schedule_due(self):
        schedules = sql("SELECT s.*, c.cron,c.paused,c.last_slot,c.timezone,c.catchup FROM schedules s "
                        "JOIN schedule_config c ON c.pipeline=s.pipeline "
                        "WHERE s.enabled=1 AND c.paused=0", fetch="all")
        current_time = time.time()
        for entry in schedules:
            name = entry["pipeline"]
            if name not in self.pipelines or self.active_run(name):
                continue
            timezone_name = entry.get("timezone") or "UTC"
            if timezone_name == "local":
                timezone_name = "UTC"
            try:
                local_zone = ZoneInfo(timezone_name)
            except (ZoneInfoNotFoundError, ValueError):
                local_zone = timezone.utc
            now_dt = datetime.now(local_zone)
            slot = now_dt.strftime("%Y-%m-%d %H:%M")
            try:
                if entry["cron"]:
                    if (entry["last_slot"] != slot and self.cron_matches(entry["cron"], now_dt)
                            and self.claim_cron_slot(name, slot)):
                        self.trigger(name, trigger="cron")
                elif (entry["every_s"] and self.claim_interval_slot(
                        name, entry["last_run"] or 0, current_time)):
                    self.trigger(name, trigger="schedule")
            except (ValueError, MaxActiveRunsError) as exc:
                self.logger.warning("Schedule %s skipped: %s", name, exc)

    def claim_interval_slot(self, pipeline, observed_last_run, current_time):
        with database.transaction() as con:
            cur = con.execute(
                "UPDATE schedules SET last_run=? WHERE pipeline=? AND enabled=1 "
                "AND COALESCE(last_run,0)=? AND "
                "COALESCE(last_run,0)<=?-every_s",
                (current_time, pipeline, observed_last_run, current_time))
            return cur.rowcount == 1

    def claim_cron_slot(self, pipeline, slot):
        with database.transaction() as con:
            cur = con.execute(
                "UPDATE schedule_config SET last_slot=? WHERE pipeline=? "
                "AND paused=0 AND cron<>'' AND "
                "EXISTS (SELECT 1 FROM schedules s WHERE s.pipeline=schedule_config.pipeline AND s.enabled=1) "
                "AND (last_slot IS NULL OR last_slot<>?)",
                (slot, pipeline, slot))
            return cur.rowcount == 1

    def _execute(self, run_id, pipeline, params, stop):
        try:
            self.event("pipeline_triggered", pipeline.name, run_id, "Run queued")
            self._execute_dag(run_id, pipeline, params, stop)
        except Exception as exc:
            self.logger.exception("Run %s coordinator failed", run_id)
            self._finish(run_id, pipeline.name, params, "failed", str(exc))
        finally:
            with self._trigger_lock:
                self.stops.pop(run_id, None)
                self._run_threads.pop(run_id, None)

    def _execute_dag(self, run_id, pipeline, params, stop):
        sql("UPDATE runs SET status='running' WHERE id=? AND status='queued'", (run_id,))
        self.event("pipeline_started", pipeline.name, run_id, "Started")
        ids = {
            task.name: sql("INSERT INTO task_runs(run_id,task,status,attempt) "
                           "VALUES (?,?,?,0)", (run_id, task.name, "queued"))
            for task in pipeline.tasks
        }
        statuses, failed, stopped, branch_resolved = {}, False, False, False
        xcom = {}
        pending = {task.name: task for task in pipeline.tasks}
        task_order = {task.name: i for i, task in enumerate(pipeline.tasks)}
        max_workers = pipeline.max_parallel_tasks
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            running = {}
            while pending or running:
                made_progress = False
                if stop.is_set():
                    stopped = True
                    for name, task in list(pending.items()):
                        if task.always:
                            continue
                        sql("UPDATE task_runs SET status='stopped',ended=? WHERE id=?",
                            (now(), ids[name]))
                        statuses[name] = "stopped"
                        del pending[name]
                        made_progress = True

                if branch_resolved:
                    for name, task in list(pending.items()):
                        if task.always:
                            continue
                        sql("UPDATE task_runs SET status='skipped',ended=? WHERE id=?",
                            (now(), ids[name]))
                        statuses[name] = "skipped"
                        del pending[name]
                        made_progress = True

                ready = sorted(
                    pending.values(),
                    key=lambda task: (-task.priority, task_order[task.name]))
                for task in ready:
                    if len(running) >= max_workers:
                        break
                    dependencies = task.depends_on or []
                    if any(dep not in statuses for dep in dependencies):
                        continue
                    dep_statuses = [statuses[dep] for dep in dependencies]
                    if dependencies and not task.always and not stopped and not stop.is_set():
                        rule = task.trigger_rule
                        failed_dependencies = any(
                            status in ("failed", "timeout", "upstream_failed")
                            for status in dep_statuses)
                        allowed = (
                            rule == "all_success"
                            and all(status == "success" for status in dep_statuses)
                            or rule == "all_done"
                            or rule == "one_failed" and failed_dependencies
                            or rule == "none_failed" and not failed_dependencies
                        )
                        if not allowed:
                            task_status = ("upstream_failed"
                                           if rule == "all_success"
                                           and failed_dependencies else "skipped")
                            sql("UPDATE task_runs SET status=?,ended=? WHERE id=?",
                                (task_status, now(), ids[task.name]))
                            statuses[task.name] = task_status
                            del pending[task.name]
                            made_progress = True
                            continue

                    semaphore = self.pool_semaphores.get(task.pool)
                    if semaphore and not semaphore.acquire(blocking=False):
                        continue
                    future = executor.submit(
                        self._run_task, run_id, pipeline, task, ids[task.name],
                        params, stop, dict(xcom))
                    running[future] = (task, semaphore)
                    del pending[task.name]
                    made_progress = True

                if not running:
                    if pending and not made_progress:
                        stop.wait(0.05)
                    continue

                completed, _ = wait(running, return_when=FIRST_COMPLETED)
                for future in completed:
                    task, semaphore = running.pop(future)
                    try:
                        status, task_xcom = future.result()
                    except Exception as exc:
                        status, task_xcom = "failed", None
                        self.logger.exception(
                            "Task runner failed for run %s task %s", run_id, task.name)
                        sql("UPDATE task_runs SET status='failed',ended=?,error=? "
                            "WHERE id=?", (now(), str(exc), ids[task.name]))
                    finally:
                        if semaphore:
                            semaphore.release()

                    if isinstance(task_xcom, dict):
                        xcom.update(task_xcom)
                        for key, value in task_xcom.items():
                            sql("INSERT INTO xcom(run_id,task,key,value) VALUES (?,?,?,?) "
                                "ON CONFLICT(run_id,task,key) DO UPDATE SET "
                                "value=excluded.value",
                                (run_id, task.name, str(key), json.dumps(value)))
                    if status == "resolved_low_risk":
                        statuses[task.name] = "success"
                        branch_resolved = True
                    elif status == "success":
                        statuses[task.name] = "success"
                    elif status == "stopped":
                        statuses[task.name] = "stopped"
                        stopped = True
                    else:
                        statuses[task.name] = status
                        failed = True

        final = "stopped" if stopped or stop.is_set() else "failed" if failed else "success"
        error = None
        if final == "failed":
            row = sql("SELECT error FROM task_runs WHERE run_id=? AND error IS NOT NULL "
                      "ORDER BY id DESC LIMIT 1", (run_id,), "one")
            error = row["error"] if row else "A task failed"
        self._finish(run_id, pipeline.name, params, final, error)

    def _finish(self, run_id, pipeline, params, final, error=None, *, interrupted=False):
        ended = now()
        with database.transaction(immediate=True) as con:
            lock = " FOR UPDATE" if database.is_postgres() else ""
            row = con.execute("SELECT status FROM runs WHERE id=?" + lock, (run_id,)).fetchone()
            if row is None:
                return
            if row[0] == "stopping":
                final = "stopped"
            con.execute("UPDATE runs SET status=?,ended=?,error=?,interrupted=? WHERE id=?",
                        (final, ended, error, int(interrupted and final == "failed"), run_id))
            remaining = "('queued','running','up_for_retry')"
            if final != "success":
                for table in ("task_runs", "task_attempts"):
                    con.execute(f"UPDATE {table} SET status=?,ended=?,error=COALESCE(error,?) "
                                f"WHERE run_id=? AND status IN {remaining}",
                                (final, ended, error, run_id))
                dataset_id = params.get("dataset_id")
                if (isinstance(dataset_id, str) and
                        self.pipeline_templates.get(pipeline, pipeline) == "generic_ingest"):
                    ingestion = con.execute("SELECT successful FROM dataset_ingestions WHERE run_id=? "
                                            "AND status='processing'", (run_id,)).fetchone()
                    if ingestion:
                        dataset_status = "partial" if ingestion[0] else final
                        con.execute("UPDATE dataset_ingestions SET status=?,ended=?,error=? WHERE run_id=?",
                                    (dataset_status, ended, error, run_id))
                    else:
                        dataset_status = final
                    con.execute("UPDATE datasets SET status=? WHERE id=? AND status='processing'",
                                (dataset_status, dataset_id))
            alert_id = params.get("alert_id")
            if alert_id:
                alert_status = {"success": "resolved", "failed": "response_failed",
                                "stopped": "response_stopped"}[final]
                con.execute("UPDATE alerts SET status=? WHERE id=? AND playbook_run_id=? "
                            "AND status='in_progress'", (alert_status, alert_id, run_id))
            kind, message = f"pipeline_{final}", error or f"Run completed: {final}"
            con.execute("INSERT INTO events(ts,kind,pipeline,run_id,msg) VALUES (?,?,?,?,?)",
                        (ended, kind, pipeline, run_id, message))
            con.execute("INSERT INTO audit(ts,actor,action,entity,entity_id,details) "
                        "VALUES (?,'system',?,'pipeline',?,?)", (ended, kind, str(run_id), message))

    def _run_task(self, run_id, pipeline, task, task_id, params, stop, xcom=None):
        total = task.retries + 1
        for attempt in range(1, total + 1):
            started = now()
            sql("INSERT INTO task_attempts(run_id,task,attempt,status,started) "
                "VALUES (?,?,?,?,?)",
                (run_id, task.name, attempt, "running", started))
            sql("UPDATE task_runs SET status='running',attempt=?,started="
                "COALESCE(started,?),error=NULL,result=NULL WHERE id=?",
                (attempt, started, task_id))
            self.log(run_id, task.name, "INFO", f"Attempt {attempt}/{total}")
            outcome, error, result = self._spawn(
                run_id, task, attempt, params, stop, xcom)
            if outcome == "success":
                result_text = str(result) if result is not None else None
                sql("UPDATE task_attempts SET status='success',ended=? "
                    "WHERE run_id=? AND task=? AND attempt=?",
                    (now(), run_id, task.name, attempt))
                metric_fields = (
                    "processed", "successful", "failed", "skipped", "stored",
                    "output_rows", "quarantined", "quality_score",
                    "output_dataset_id", "output_dataset_ids",
                    "products_loaded", "orders_loaded",
                )
                counts = {
                    key: result[key] for key in metric_fields
                    if isinstance(result, dict) and key in result
                    and isinstance(result[key], (int, float, str, list))
                }
                sql("UPDATE task_runs SET status='success',ended=?,result=?,metrics=? WHERE id=?",
                    (now(), result_text, json.dumps(counts), task_id))
                self.event("task_success", pipeline.name, run_id,
                           f"{task.name}: success")
                if isinstance(result, dict):
                    return "success", result
                return (result_text if result_text == "resolved_low_risk"
                        else "success"), None
            if outcome == "stopped":
                sql("UPDATE task_attempts SET status='stopped',ended=?,error=? "
                    "WHERE run_id=? AND task=? AND attempt=?",
                    (now(), error, run_id, task.name, attempt))
                counts = {
                    key: result[key] for key in (
                        "processed", "successful", "failed", "quality_score",
                        "output_rows", "quarantined")
                    if isinstance(result, dict) and key in result
                    and isinstance(result[key], (int, float))
                }
                sql("UPDATE task_runs SET status='stopped',ended=?,error=?,metrics=? WHERE id=?",
                    (now(), error, json.dumps(counts), task_id))
                self.log(run_id, task.name, "WARNING", "Stopped by signal")
                return "stopped", None
            sql("UPDATE task_attempts SET status=?,ended=?,error=? "
                "WHERE run_id=? AND task=? AND attempt=?",
                (outcome, now(), error, run_id, task.name, attempt))
            self.event(f"task_{outcome}", pipeline.name, run_id,
                       f"{task.name}: {outcome} attempt {attempt}/{total}")
            if attempt < total:
                sql("UPDATE task_runs SET status='up_for_retry',error=? WHERE id=?",
                    (error, task_id))
                delay = task.retry_delay * (2 ** (attempt - 1))
                self.log(run_id, task.name, "WARNING",
                         f"Retry in {delay} seconds (exponential backoff)")
                self.event("task_retry", pipeline.name, run_id,
                           f"{task.name}: retry scheduled")
                if stop.wait(delay):
                    sql("UPDATE task_runs SET status='stopped',ended=? WHERE id=?",
                        (now(), task_id))
                    return "stopped", None
            else:
                sql("UPDATE task_runs SET status=?,error=?,ended=? WHERE id=?",
                    ("timeout" if outcome == "timeout" else "failed",
                     error, now(), task_id))
                return outcome, None

    def _drain(self, queue, run_id, task):
        error, result = None, None
        while True:
            try:
                message = queue.get_nowait()
            except (Empty, EOFError, OSError, ValueError):
                return error, result
            if message[0] == "log":
                self.log(run_id, task, message[1], message[2])
            elif message[0] == "error":
                error = message[1]
            elif message[0] == "result":
                result = message[1]

    def _spawn(self, run_id, task, attempt, params, stop, xcom=None):
        run = sql("SELECT pipeline FROM runs WHERE id=?", (run_id,), "one")
        chaos = self.chaos.get((run["pipeline"], task.name)) if run else None
        if chaos and chaos.get("fail_once") and attempt == 1:
            return "failed", "CHAOS: simulated first-attempt failure", None
        if chaos and chaos.get("timeout"):
            return "timeout", "CHAOS: simulated task timeout", None
        queue = MP.Queue()
        cancel = MP.Event()
        ready = MP.Event()
        ctx = {"run_id": run_id, "attempt": attempt, "params": params,
               "pipeline": run["pipeline"] if run else "", "task": task.name,
               "xcom": dict(xcom or {}), "cancel": cancel}
        process = MP.Process(target=_child, args=(task.fn, ctx, queue, ready), daemon=True)
        outcome = error = result = None
        try:
            process.start()
            startup_deadline = time.monotonic() + 60
            started = None
            while process.is_alive():
                drained_error, drained_result = self._drain(queue, run_id, task.name)
                error = drained_error or error
                result = drained_result if drained_result is not None else result
                if stop.is_set():
                    outcome = "stopped"
                    cancel.set()
                    if task.fn.__name__ == "stream_cyber":
                        process.join(3)
                    break
                current = time.monotonic()
                if started is None:
                    if ready.is_set():
                        started = current
                    elif current > startup_deadline:
                        outcome = "failed"
                        error = "Task worker did not start within 60 seconds"
                        self.log(run_id, task.name, "ERROR", error)
                        break
                if started is not None and task.timeout and current - started > task.timeout:
                    outcome = "timeout"
                    error = f"Timeout: exceeded {task.timeout} seconds"
                    self.log(run_id, task.name, "ERROR", error)
                    break
                stop.wait(0.1)
            if process.is_alive():
                process.terminate()
            process.join(2)
            drained_error, drained_result = self._drain(queue, run_id, task.name)
            if outcome is None:
                outcome = "stopped" if stop.is_set() else ("success" if process.exitcode == 0 else "failed")
            return (outcome, error or drained_error or (
                f"Process exited with code {process.exitcode}" if outcome == "failed" else None),
                    drained_result if drained_result is not None else result)
        finally:
            if process.pid is not None:
                if process.is_alive():
                    process.kill()
                    process.join(2)
                process.close()
            queue.close()

    def create_alert(self, row, source="csv"):
        risk_score = row.get("risk_score")
        if risk_score in ("", None):
            risk_score = (estimate_risk_score(row["severity"], row["anomaly"])
                          if row.get("anomaly") is not None else None)
        else:
            risk_score = float(risk_score)
            if not math.isfinite(risk_score):
                raise ValueError("Risk score must be finite")
        source_status = row.get("source_status")
        if source_status in ("", None):
            source_status = None
        sql("""INSERT INTO alerts(ts,src_ip,dst_ip,attack_type,severity,
            anomaly,risk_score,source_status,status,source)
            VALUES (?,?,?,?,?,?,?,?,'new',?)
            ON CONFLICT(ts,src_ip,dst_ip) DO UPDATE SET
            attack_type=excluded.attack_type,severity=excluded.severity,
            anomaly=excluded.anomaly,
            risk_score=COALESCE(excluded.risk_score,alerts.risk_score),
            source_status=COALESCE(excluded.source_status,alerts.source_status),
            source=excluded.source""",
            (row["ts"], row["src_ip"], row["dst_ip"], row["attack_type"],
             row["severity"], row["anomaly"], risk_score, source_status, source))
        alert = sql("SELECT id FROM alerts WHERE ts=? AND src_ip=? AND dst_ip=?",
                    (row["ts"], row["src_ip"], row["dst_ip"]), "one")
        alert_id = alert["id"]
        sql("INSERT INTO alert_history(alert_id,ts,src_ip,dst_ip,attack_type,"
            "severity,anomaly) VALUES (?,?,?,?,?,?,?)",
            (alert_id, row["ts"], row["src_ip"], row["dst_ip"],
             row["attack_type"], row["severity"], row["anomaly"]))
        self.audit("system", "alert_created", "alert", alert_id,
                   f"{source}: {row['attack_type']} / {row['severity']}")
        return alert_id

    def run_playbook(self, name, alert_id, trigger="manual", threshold=60):
        if name not in self.pipelines or self.pipelines[name].kind != "playbook":
            raise ValueError("Unknown playbook")
        return self.trigger(name, trigger=trigger,
                            params={"alert_id": alert_id, "threshold": threshold})

    def set_playbook_auto_paused(self, name, paused):
        if name not in self.pipelines or self.pipelines[name].kind != "playbook":
            raise ValueError("Unknown playbook")
        if type(paused) is not bool:
            raise ValueError("paused must be a boolean")
        with self._trigger_lock:
            if paused:
                database.execute("INSERT INTO playbook_dispatch_pauses(pipeline) VALUES (?) "
                                 "ON CONFLICT DO NOTHING", (name,))
            else:
                database.execute("DELETE FROM playbook_dispatch_pauses WHERE pipeline=?", (name,))
        return {"paused": paused}

    def stop_playbook(self, name):
        with self._trigger_lock:
            result = self.set_playbook_auto_paused(name, True)
            active = self.active_run(name)
            result["run_id"] = active["id"] if active and self.stop(active["id"]) else None
            return result

    def dispatch_alert(self, alert_id):
        alert = sql(f"SELECT {ALERT_PLAYBOOK} AS playbook FROM alerts WHERE id=? "
                    "AND status='new' AND severity IN ('High','Medium')",
                    (*ALERT_PLAYBOOK_PATTERNS, alert_id), "one")
        if not alert:
            return None
        try:
            return self.run_playbook(alert["playbook"], alert_id, trigger="alert")
        except (RuntimeError, ValueError):
            return None

    def set_alert_status(self, alert_id, status, actor="manual"):
        if status not in ("resolved", "ignored"):
            raise ValueError(status)
        sql("UPDATE alerts SET status=? WHERE id=?", (status, alert_id))
        self.audit(actor, f"alert_{status}", "alert", alert_id, "")

    def pending_auto_alerts(self):
        return sql("SELECT id FROM alerts WHERE status='new' "
                   "AND COALESCE(source,'')<>'simulate' "
                   "AND severity IN ('High','Medium') "
                   "AND NOT EXISTS (SELECT 1 FROM playbook_dispatch_pauses "
                   f"WHERE pipeline={ALERT_PLAYBOOK}) ORDER BY id LIMIT 200",
                   ALERT_PLAYBOOK_PATTERNS, fetch="all")

    def evaluate_alert_rules(self, as_of=None):
        recent = sql("SELECT id,status,ended FROM runs ORDER BY id DESC LIMIT 3", fetch="all")
        if len(recent) == 3 and all(run["status"] == "failed" for run in recent):
            self._record_rule("pipeline_failure_streak", recent[0]["ended"], "3 recent runs failed")
        as_of = as_of or datetime.now(timezone.utc)
        active = sql("SELECT id,pipeline,status,started,resumed_at,params FROM runs "
                     "WHERE category='stream' AND status='running'", fetch="all")
        for run in active:
            with database.connection() as con:
                progress = read_progress(con, checkpoint_key(run["pipeline"]))
            interval = json.loads(run["params"] or "{}").get("interval", 0.5)
            health, _, _ = stream_health(run, progress, interval, as_of)
            if health == "unhealthy":
                self._report_stream_silence(run["id"], run["pipeline"], interval, as_of)

    @staticmethod
    def _report_stream_silence(run_id, pipeline, interval, as_of):
        with database.transaction(immediate=True) as con:
            database.lock_key(con, "miniflow:alert-rule:stream_silence")
            run = con.execute("SELECT status,started,resumed_at FROM runs WHERE id=?",
                              (run_id,)).fetchone()
            if run is None or run["status"] != "running":
                return
            progress = read_progress(con, checkpoint_key(pipeline))
            health, heartbeat, threshold = stream_health(dict(run), progress, interval, as_of)
            if health != "unhealthy":
                return
            rule = con.execute("SELECT id,enabled FROM alert_rules WHERE name='stream_silence' "
                               "ORDER BY id LIMIT 1").fetchone()
            if rule is None or not rule["enabled"]:
                return
            recorded = con.execute(
                "INSERT INTO stream_silence_reports(run_id,heartbeat,reported_at) VALUES (?,?,?) "
                "ON CONFLICT(run_id) DO UPDATE SET heartbeat=excluded.heartbeat,"
                "reported_at=excluded.reported_at WHERE stream_silence_reports.heartbeat<>excluded.heartbeat",
                (run_id, heartbeat, now()))
            if recorded.rowcount:
                con.execute("UPDATE alert_rules SET last_triggered=? WHERE id=?", (now(), rule["id"]))
                con.execute("INSERT INTO audit(ts,actor,action,entity,entity_id,details) "
                            "VALUES (?,'system','alert_rule_triggered','alert_rule','stream_silence',?)",
                            (now(), f"{pipeline} run #{run_id} has not advanced for {threshold:g} seconds"))

    def _record_rule(self, rule, occurrence, message):
        if occurrence is None:
            return
        with database.transaction(immediate=True) as con:
            database.lock_key(con, f"miniflow:alert-rule:{rule}")
            changed = con.execute(
                "UPDATE alert_rules SET last_triggered=? WHERE id=(SELECT MIN(id) FROM alert_rules "
                "WHERE name=?) AND enabled=1 AND (last_triggered IS NULL OR last_triggered<?)",
                (now(), rule, occurrence))
            if changed.rowcount:
                con.execute("INSERT INTO audit(ts,actor,action,entity,entity_id,details) "
                            "VALUES (?,'system','alert_rule_triggered','alert_rule',?,?)",
                            (now(), rule, message))

    def stream_state(self, name="stream_cyber"):
        pipeline = self.pipelines.get(name)
        if not pipeline or pipeline.kind != "stream":
            raise KeyError("Unknown stream pipeline")
        with database.connection() as con:
            progress = read_progress(con, checkpoint_key(name))
            row = con.execute("SELECT id,status,params,error,started,ended,resumed_at,interrupted,"
                              "recovery_mode FROM runs WHERE pipeline=? ORDER BY id DESC LIMIT 1",
                              (name,)).fetchone()
        run = dict(row) if row else None
        params = json.loads(run["params"] or "{}") if run else {}
        interval = params.get("interval", 0.5)
        health, _, threshold = stream_health(run, progress, interval)
        state = {"pipeline": name, "run_id": run["id"] if run else None,
                 "state": run["status"] if run else "stopped", "health": health,
                 "error": run["error"] if run else None, "interval": interval,
                 "limit": params.get("limit", 0), "silence_threshold_s": threshold,
                 "mode": run["recovery_mode"] if run else None,
                 "interrupted": bool(run and run["interrupted"]),
                 "migration_blocked": bool(progress["migration_blocked"])}
        state.update({key: progress[key] for key in ("key", "generation", "consumer_offset",
                     "producer_offset", "updated_at", "processed_count", "failed_count")})
        state["offset"] = state["consumer_offset"]
        state["throughput"] = 0.0
        if run:
            delta = _duration(run["started"], run["ended"])
            if delta and state["updated_at"] and state["updated_at"] >= run["started"]:
                row = database.fetch_one("SELECT COUNT(*) n FROM stream_events WHERE run_id=?",
                                         (run["id"],))
                state["throughput"] = round(row["n"] / delta, 2)
        return state

    def feed_state(self):
        if "stream_cyber" not in self.pipelines:
            return {"state": "stopped", "interval": 0.5, "offset": 0}
        return self.stream_state()

    def set_stream_paused(self, name, paused):
        current = self.stream_state(name)
        if current["limit"]:
            raise ValueError("Only continuous streams can be paused")
        old, new = ("running", "paused") if paused else ("paused", "running")
        changed = database.execute("UPDATE runs SET status=?,resumed_at=COALESCE(?,resumed_at) "
                                   "WHERE id=? AND status=?",
                                   (new, None if paused else now(), current["run_id"], old))
        if not changed["rowcount"]:
            raise ValueError(f"Stream must be {old}")
        self.event("stream_" + new, name, current["run_id"], f"Stream {new}")
        return {**self.stream_state(name), "mode": "pause" if paused else "unpause"}

    def contracts(self):
        rows = sql("SELECT * FROM contracts ORDER BY task", fetch="all")
        return rows

    def register_contract(self, task, input_contract=None, output_contract=None,
                         description="", dataset=None, severity="FAILED",
                         failure_policy="FAIL", required_columns=None,
                         column_types=None, nullable=None, accepted_values=None,
                         minimums=None, maximums=None, unique_columns=None,
                         primary_keys=None, actor="manual"):
        if not isinstance(task, str) or not task.strip():
            raise ValueError("Contract task is required")
        definition = {
            "dataset": dataset,
            "required_columns": required_columns or [],
            "column_types": column_types or {},
            "nullable": nullable or {},
            "accepted_values": accepted_values or {},
            "minimums": minimums or {},
            "maximums": maximums or {},
            "unique_columns": unique_columns or [],
            "primary_keys": primary_keys or [],
            "severity": severity,
            "failure_policy": failure_policy,
            "description": description,
            "input_contract": input_contract or {},
            "output_contract": output_contract or {},
        }
        with database.transaction(immediate=True) as con:
            existing = con.execute(
                "SELECT version FROM contract_versions WHERE contract_id=? ORDER BY version DESC LIMIT 1",
                (task,)).fetchone()
            version = int(existing[0]) + 1 if existing else 1
            con.execute(
                "INSERT INTO contract_versions "
                "(contract_id,version,dataset,definition,created_at)"
                " VALUES (?,?,?,?,?)",
                (task, version, dataset or "", json.dumps(definition, allow_nan=False), now()))
            con.execute(
                "INSERT INTO contracts(task,input_contract,output_contract)"
                " VALUES (?,?,?) ON CONFLICT(task) DO UPDATE SET "
                "input_contract=excluded.input_contract,output_contract=excluded.output_contract",
                (task, json.dumps(input_contract or definition, allow_nan=False),
                 json.dumps(output_contract or definition, allow_nan=False)))
        self.audit(actor, "contract_registered", "contract", task,
                   f"version={version}")
        return {"contract_id": task, "version": version, "definition": definition}

    def contract_versions(self, contract_id=None):
        if contract_id:
            return sql("SELECT * FROM contract_versions WHERE contract_id=? "
                       "ORDER BY version DESC", (contract_id,), "all")
        return sql("SELECT * FROM contract_versions ORDER BY contract_id,version DESC",
                   fetch="all")

    def validate_contract(self, contract_id, dataset_id, rows, run_id=None,
                         severity="FAILED"):
        row = sql("SELECT input_contract FROM contracts WHERE task=?",
                  (contract_id,), "one")
        if not row:
            raise KeyError("Contract not registered")
        contract = json.loads(row["input_contract"] or "{}")
        if not isinstance(rows, list):
            raise ValueError("Contract validation rows must be a list")
        problems = []
        required = contract.get("required_columns") or []
        types = contract.get("column_types") or {}
        allowed = contract.get("accepted_values") or {}
        minimums = contract.get("minimums") or {}
        maximums = contract.get("maximums") or {}
        for index, record in enumerate(rows):
            if not isinstance(record, dict):
                problems.append({"row": index + 1, "error": "record must be an object"})
                continue
            missing = [column for column in required if column not in record]
            if missing:
                problems.append({"row": index + 1, "error": "missing columns",
                                "columns": missing})
            unexpected = set(record) - set(required) - set(types)
            if unexpected:
                problems.append({"row": index + 1, "error": "unexpected columns",
                                "columns": sorted(unexpected)})
            for column, expected in types.items():
                if column not in record:
                    continue
                value = record[column]
                valid = (isinstance(value, str) if expected == "str"
                         else isinstance(value, int) and not isinstance(value, bool)
                         if expected == "integer"
                         else isinstance(value, (int, float)) and not isinstance(value, bool)
                         if expected == "number"
                         else isinstance(value, bool) if expected == "boolean"
                         else isinstance(value, dict) if expected == "object"
                         else True)
                if not valid:
                    problems.append({"row": index + 1, "error": "invalid type",
                                    "column": column, "expected": expected})
            for column, values in allowed.items():
                if column in record and record[column] not in values:
                    problems.append({"row": index + 1, "error": "invalid value",
                                    "column": column})
            for column, minimum in minimums.items():
                if column in record and isinstance(record[column], (int, float)):
                    if record[column] < minimum:
                        problems.append({"row": index + 1, "error": "below minimum",
                                        "column": column})
            for column, maximum in maximums.items():
                if column in record and isinstance(record[column], (int, float)):
                    if record[column] > maximum:
                        problems.append({"row": index + 1, "error": "above maximum",
                                        "column": column})
        status = "FAILED" if problems else "PASS"
        details = json.dumps(problems, allow_nan=False)
        sql("INSERT INTO contract_validations "
            "(contract_id,run_id,dataset_id,status,severity,details,created_at)"
            " VALUES (?,?,?,?,?,?,?)",
            (contract_id, run_id, dataset_id, status, severity, details, now()))
        return {"status": status, "failed_checks": len(problems),
                "errors": problems}

    def lineage(self):
        return sql("SELECT * FROM lineage ORDER BY id DESC LIMIT 200",
                   fetch="all")

    def quality_checks(self):
        return sql(
            "SELECT q.*,t.error AS task_error FROM data_quality q "
            "LEFT JOIN task_runs t ON t.run_id=q.run_id AND t.task=q.task "
            "ORDER BY q.id DESC LIMIT 200", fetch="all")

    def run_metrics(self):
        statuses = {}
        for row in sql("SELECT pipeline,status,COUNT(*) n FROM runs GROUP BY pipeline,status",
                       fetch="all"):
            statuses.setdefault(row["pipeline"], {})[row["status"]] = row["n"]
        pipelines = []
        for name in list(self.pipelines):
            stats = statuses.get(name, {})
            total = sum(stats.values())
            rows = sql("SELECT started,ended FROM runs WHERE pipeline=? AND ended IS NOT NULL "
                       "ORDER BY id DESC LIMIT 200", (name,), "all")
            durations = sorted(d for row in rows
                               if (d := _duration(row["started"], row["ended"])) is not None)
            success = stats.get("success", 0)
            pipelines.append({"pipeline": name, "runs": total, "success": success,
                              "failed": stats.get("failed", 0), "running": stats.get("running", 0),
                              "success_rate": round(success / total * 100, 1) if total else 0,
                              "avg_duration_s": round(sum(durations) / len(durations), 2) if durations else 0,
                              "p95_duration_s": durations[math.ceil(len(durations)*0.95)-1] if durations else 0})
        retries = sql("SELECT COUNT(*) n FROM task_attempts WHERE attempt>1", fetch="one")["n"]
        records = sql("SELECT COALESCE(SUM(processed),0) AS processed,"
                      "COALESCE(SUM(successful),0) AS successful,COALESCE(SUM(failed),0) AS failed "
                      "FROM dataset_ingestions", fetch="one")
        return {"pipelines": pipelines, "retries": retries,
                "records": {key: int(value) for key, value in records.items()},
                "streams": sql("SELECT key,generation,producer_offset,consumer_offset,updated_at,"
                               "processed_count,failed_count FROM stream_progress ORDER BY key", fetch="all"),
                "alert_rules": sql("SELECT * FROM alert_rules", fetch="all")}

    def registry(self):
        return sql("SELECT * FROM pipeline_registry ORDER BY name", fetch="all")

    def workflow_versions(self, name):
        return sql("SELECT id,pipeline,version,definition,change_description,"
                   "changed_by,created_at FROM workflow_versions "
                   "WHERE pipeline=? ORDER BY version DESC", (name,), "all")

    def create_pool(self, name, capacity, description=""):
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Pool name is required")
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("Pool capacity must be a positive integer")
        stamp = now()
        sql("INSERT INTO resource_pools(name,capacity,description,created_at,modified_at)"
            " VALUES (?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
            "capacity=excluded.capacity,description=excluded.description,"
            "modified_at=excluded.modified_at",
            (name.strip(), capacity, description, stamp, stamp))
        self.pool_limits[name.strip()] = capacity
        self.pool_semaphores[name.strip()] = threading.BoundedSemaphore(capacity)
        self.audit("manual", "pool_update", "resource_pool", name, str(capacity))
        return self.resource_pools()

    def delete_pool(self, name):
        occupied = sql("SELECT COUNT(*) n FROM pool_allocations "
                       "WHERE pool_name=? AND status='occupied'", (name,), "one")
        if occupied and occupied["n"]:
            raise ValueError("Pool has occupied task allocations")
        changed = database.execute("DELETE FROM resource_pools WHERE name=?", (name,))
        if changed["rowcount"] != 1:
            raise KeyError("Pool not found")
        self.pool_limits.pop(name, None)
        self.pool_semaphores.pop(name, None)
        self.audit("manual", "pool_delete", "resource_pool", name)
        return {"deleted": name}

    def resource_pools(self):
        rows = sql("SELECT * FROM resource_pools ORDER BY name", fetch="all")
        return rows

    def worker_state(self):
        workers = sql("SELECT * FROM workers ORDER BY heartbeat DESC", fetch="all")
        allocations = sql("SELECT * FROM pool_allocations "
                          "WHERE status='occupied' ORDER BY started_at DESC",
                          fetch="all")
        return {"workers": workers, "allocations": allocations,
                "queue_size": sum(1 for r in sql(
                    "SELECT status FROM task_runs WHERE status='queued'",
                    fetch="all"))}

    def register_worker(self, worker_id, hostname=""):
        if not isinstance(worker_id, str) or not worker_id.strip():
            raise ValueError("Worker ID is required")
        stamp = now()
        sql("INSERT INTO workers(id,status,hostname,heartbeat,started_at,metrics)"
            " VALUES (?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET "
            "status='idle',hostname=excluded.hostname,heartbeat=excluded.heartbeat,"
            "started_at=COALESCE(workers.started_at,excluded.started_at)",
            (worker_id.strip(), "idle", hostname, stamp, stamp, "{}"))
        self.audit("manual", "worker_registered", "worker", worker_id)
        return self.worker_state()

    def worker_heartbeat(self, worker_id):
        changed = database.execute(
            "UPDATE workers SET heartbeat=?,status='idle' WHERE id=?",
            (now(), worker_id))
        if changed["rowcount"] != 1:
            raise KeyError("Worker not found")
        return {"worker_id": worker_id, "heartbeat": now()}

    @staticmethod
    def _hash_password(password):
        if not isinstance(password, str) or len(password) < 12:
            raise ValueError("Password must be at least 12 characters")
        salt = secrets.token_hex(16)
        digest = pbkdf2_hmac("sha256", password.encode(), salt.encode(), 200000).hex()
        return f"pbkdf2_sha256${salt}${digest}"

    @staticmethod
    def _verify_password(password, encoded):
        try:
            algorithm, salt, digest = encoded.split("$", 2)
            if algorithm != "pbkdf2_sha256":
                return False
            candidate = pbkdf2_hmac(
                "sha256", password.encode(), salt.encode(), 200000).hex()
            return hmac.compare_digest(candidate, digest)
        except (AttributeError, ValueError):
            return False

    def create_user(self, username, password, role="VIEWER", workspace_id=None):
        if not re.fullmatch(r"[A-Za-z0-9_.-]{2,80}", username or ""):
            raise ValueError("Invalid username")
        if role not in {"OWNER", "ADMIN", "EDITOR", "VIEWER"}:
            raise ValueError("Invalid role")
        with database.transaction(immediate=True) as con:
            con.execute(
                "INSERT INTO users(username,password_hash,role,workspace_id,active,created_at)"
                " VALUES (?,?,?,?,?,?)",
                (username, self._hash_password(password), role, workspace_id, 1, now()))
        self.audit("admin", "user_created", "user", username)
        return {"username": username, "role": role, "workspace_id": workspace_id}

    def login(self, username, password):
        row = sql("SELECT id,password_hash,role,workspace_id,active FROM users "
                  "WHERE username=?", (username,), "one")
        if not row or not row["active"] or not self._verify_password(password, row["password_hash"]):
            raise ValueError("Invalid username or password")
        session_id = secrets.token_urlsafe(32)
        expires = (datetime.now(timezone.utc) + timedelta(hours=12)).strftime(
            "%Y-%m-%d %H:%M:%S")
        sql("INSERT INTO sessions(id,user_id,expires_at,created_at)"
            " VALUES (?,?,?,?)",
            (session_id, row["id"], expires, now()))
        self.audit(username, "login", "session", session_id[:8])
        return {"token": session_id, "username": username,
                "role": row["role"], "workspace_id": row["workspace_id"]}

    def logout(self, session_id):
        database.execute("DELETE FROM sessions WHERE id=?", (session_id,))

    def session_user(self, session_id):
        row = sql(
            "SELECT u.id,u.username,u.role,u.workspace_id,s.expires_at "
            "FROM sessions s JOIN users u ON u.id=s.user_id "
            "WHERE s.id=? AND u.active=1", (session_id,), "one")
        if not row:
            return None
        expires = datetime.fromisoformat(row["expires_at"]).replace(tzinfo=timezone.utc)
        if expires <= datetime.now(timezone.utc):
            database.execute("DELETE FROM sessions WHERE id=?", (session_id,))
            return None
        return row

    def users(self):
        return sql("SELECT id,username,role,workspace_id,active,created_at "
                   "FROM users ORDER BY username", fetch="all")

    def create_workspace(self, name):
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Workspace name is required")
        stamp = now()
        row = sql("INSERT INTO workspaces(name,created_at) VALUES (?,?)",
                  (name.strip(), stamp), "one")
        return {"name": name.strip(), "created_at": stamp}

    def workspaces(self):
        return sql("SELECT * FROM workspaces ORDER BY name", fetch="all")

    def profile_dataset(self, dataset_id, rows, run_id=None):
        if not isinstance(rows, list):
            raise ValueError("Profiling rows must be a list")
        columns = {}
        for record in rows:
            if not isinstance(record, dict):
                continue
            for column, value in record.items():
                stat = columns.setdefault(column, {
                    "count": 0, "missing": 0, "distinct": set(),
                    "minimum": None, "maximum": None,
                })
                stat["count"] += 1
                if value is None or value == "":
                    stat["missing"] += 1
                else:
                    try:
                        stat["distinct"].add(json.dumps(value, sort_keys=True))
                    except TypeError:
                        stat["distinct"].add(str(value))
                    if isinstance(value, (int, float)) and not isinstance(value, bool):
                        stat["minimum"] = value if stat["minimum"] is None else min(stat["minimum"], value)
                        stat["maximum"] = value if stat["maximum"] is None else max(stat["maximum"], value)
        profile = {
            "row_count": len(rows),
            "column_count": len(columns),
            "columns": {
                name: {
                    "missing_percent": round(
                        100 * stat["missing"] / max(1, stat["count"]), 2),
                    "distinct_count": len(stat["distinct"]),
                    "minimum": stat["minimum"],
                    "maximum": stat["maximum"],
                } for name, stat in columns.items()
            },
        }
        sql("INSERT INTO data_profiles(dataset_id,run_id,profile,created_at)"
            " VALUES (?,?,?,?)",
            (dataset_id, run_id, json.dumps(profile, allow_nan=False), now()))
        return profile

    def quarantine_record(self, dataset_id, run_id, row_number, record, errors):
        sql("INSERT INTO quarantine(dataset_id,run_id,row_number,original_record,"
            "validation_errors,resolution_status,created_at)"
            " VALUES (?,?,?,?,?,?,?)",
            (dataset_id, run_id, row_number, json.dumps(record, allow_nan=False),
             json.dumps(errors, allow_nan=False), "open", now()))

    def quarantine(self, status=None):
        if status:
            return sql("SELECT * FROM quarantine WHERE resolution_status=? "
                       "ORDER BY id DESC", (status,), "all")
        return sql("SELECT * FROM quarantine ORDER BY id DESC", fetch="all")

    def resolve_quarantine(self, quarantine_id, status="resolved"):
        if status not in {"open", "resolved", "rejected"}:
            raise ValueError("Invalid quarantine status")
        changed = database.execute(
            "UPDATE quarantine SET resolution_status=?,resolved_at=? WHERE id=?",
            (status, now(), quarantine_id))
        if changed["rowcount"] != 1:
            raise KeyError("Quarantine record not found")
        return {"id": quarantine_id, "resolution_status": status}

    def alerts(self, severity=None, attack_type=None, status=None):
        clauses, args = [], []
        for column, value in (("severity", severity), ("attack_type", attack_type),
                              ("status", status)):
            if value:
                clauses.append(f"{column}=?")
                args.append(value)
        query = "SELECT * FROM alerts"
        if clauses:
            query += " WHERE " + " AND ".join(clauses)
        query += " ORDER BY id DESC LIMIT 200"
        return sql(query, args, "all")

    def dashboard(self):
        today = datetime.now(timezone.utc).date()
        tomorrow = today + timedelta(days=1)
        today = sql("SELECT COUNT(*) n FROM alerts WHERE ts>=? AND ts<?",
                    (today.strftime("%Y-%m-%d"), tomorrow.strftime("%Y-%m-%d")),
                    "one")["n"]
        open_count = sql("SELECT COUNT(*) n FROM alerts "
                         "WHERE status IN ('new','in_progress')", fetch="one")["n"]
        runs = sql("SELECT COUNT(*) n FROM runs WHERE pipeline IN "
                   "('respond_ddos','respond_malware','respond_intrusion')",
                   fetch="one")["n"]
        success = sql("SELECT COUNT(*) n FROM runs WHERE pipeline IN "
                      "('respond_ddos','respond_malware','respond_intrusion') "
                      "AND status='success'", fetch="one")["n"]
        blocked = sql("SELECT COUNT(*) n FROM blocked_ips", fetch="one")["n"]
        tickets = sql("SELECT COUNT(*) n FROM tickets", fetch="one")["n"]
        by_type = sql("SELECT attack_type,COUNT(*) n FROM alerts "
                      "GROUP BY attack_type ORDER BY n DESC", fetch="all")
        over_time = sql("SELECT substr(CAST(ts AS TEXT),1,13) AS \"hour\","
                        "COUNT(*) n FROM alerts GROUP BY 1 ORDER BY 1", fetch="all")
        run_statuses = {row["status"]: row["n"] for row in sql(
            "SELECT status,COUNT(*) n FROM runs GROUP BY status",
            fetch="all")}
        run_total = sum(run_statuses.values())
        run_success = run_statuses.get("success", 0)
        run_failed = run_statuses.get("failed", 0) + run_statuses.get("timeout", 0)
        completed_runs = run_success + run_failed
        task_statuses = {row["status"]: row["n"] for row in sql(
            "SELECT status,COUNT(*) n FROM task_runs GROUP BY status",
            fetch="all")}
        latest_task_executions = sql(
            "SELECT tr.run_id,r.pipeline,tr.task,tr.status,tr.attempt,"
            "tr.started,tr.ended "
            "FROM task_runs tr JOIN runs r ON r.id=tr.run_id "
            "ORDER BY tr.id DESC LIMIT 10", fetch="all")
        for task in latest_task_executions:
            task["task_type"] = self._task_type(task["pipeline"], task["task"])
            task["duration"] = _duration(task["started"], task["ended"])
        task_total = sum(task_statuses.values())
        return {"alerts_today": today, "open_alerts": open_count,
                "playbook_runs": runs,
                "success_rate": round(success / runs * 100, 1) if runs else 0,
                "blocked_ips": blocked, "tickets": tickets,
                "by_type": by_type, "over_time": over_time,
                "run_statuses": run_statuses, "run_total": run_total,
                "run_success": run_success, "run_failed": run_failed,
                "run_running": sum(run_statuses.get(status, 0)
                                   for status in ("running", "paused", "stopping")),
                "run_pending": run_statuses.get("queued", 0),
                "run_success_rate": round(run_success / completed_runs * 100, 1)
                if completed_runs else 0,
                "task_statuses": task_statuses, "task_total": task_total,
                "task_success": task_statuses.get("success", 0),
                "task_failed": (task_statuses.get("failed", 0)
                                + task_statuses.get("timeout", 0)),
                "latest_task_executions": latest_task_executions}

    def run_history(self, limit=50, before_id=None):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Run history limit must be between 1 and 100")
        if before_id is not None and (type(before_id) is not int or before_id < 1):
            raise ValueError("Run history cursor must be a positive run id")
        query = "SELECT * FROM runs"
        args = []
        if before_id is not None:
            query += " WHERE id<?"
            args.append(before_id)
        query += " ORDER BY id DESC LIMIT ?"
        args.append(limit)
        runs = sql(query, args, "all")
        for run in runs:
            run["duration"] = _duration(run["started"], run["ended"])
        return runs

    def _task_type(self, pipeline_name, task_name):
        pipeline = self.pipelines.get(pipeline_name)
        if not pipeline:
            return None
        task = next((item for item in pipeline.tasks if item.name == task_name), None)
        if not task:
            return None
        return getattr(task.fn, "__name__", type(task.fn).__name__)

    def state(self, view=None):
        runs = self.run_history()
        totals = {r["status"]: r["n"] for r in sql(
            "SELECT status,COUNT(*) n FROM runs GROUP BY status", fetch="all")}
        return self._full_state(runs, totals, view)

    def pipeline_states(self):
        summaries = {}
        for row in sql("SELECT pipeline,status,COUNT(*) n FROM runs GROUP BY pipeline,status",
                       fetch="all"):
            summaries.setdefault(row["pipeline"], {})[row["status"]] = row["n"]
        schedules = {row["pipeline"]: row for row in sql(
            "SELECT s.pipeline,s.enabled,s.every_s,c.cron,c.paused FROM schedules s "
            "JOIN schedule_config c ON c.pipeline=s.pipeline", fetch="all")}
        latest = {row["pipeline"]: row for row in sql(
            "SELECT r.id,r.pipeline,r.status,r.started FROM runs r JOIN "
            "(SELECT pipeline,MAX(id) id FROM runs GROUP BY pipeline) q ON q.id=r.id",
            fetch="all")}
        active_ids = {row["pipeline"]: row["id"] for row in sql(
            f"SELECT pipeline,MAX(id) id FROM runs WHERE status IN {ACTIVE} GROUP BY pipeline",
            fetch="all")}
        paused_playbooks = {row["pipeline"] for row in sql(
            "SELECT pipeline FROM playbook_dispatch_pauses", fetch="all")}
        pipelines = []
        for name, pipeline in list(self.pipelines.items()):
            stats = summaries.get(name, {})
            pipelines.append({
                "name": name, "description": pipeline.description,
                "kind": pipeline.kind, "every_s": pipeline.every_s,
                "template": self.pipeline_templates.get(name), "parameters": pipeline.params or {},
                "tasks": [{"name": t.name, "retries": t.retries,
                           "timeout": t.timeout, "depends_on": t.depends_on or [],
                           "trigger_rule": getattr(t, "trigger_rule", "all_success"),
                           "pool": getattr(t, "pool", "default"),
                           "priority": getattr(t, "priority", 10)}
                          for t in pipeline.tasks],
                "stats": stats, "total": sum(stats.values()), "last": latest.get(name),
                "schedule": schedules.get(name), "active_run": active_ids.get(name),
                "auto_dispatch_paused": name in paused_playbooks,
            })
        return pipelines

    def _full_state(self, runs, totals, view=None):
        include = lambda *pages: view is None or view in pages
        return {"totals": totals, "total_runs": sum(totals.values()),
                "runs": runs, "pipelines": self.pipeline_states(),
                "dashboard": self.dashboard() if include("dashboard") else {},
                "alerts": self.alerts() if include("dashboard", "alerts", "playbooks") else [],
                "blocked_ips": sql("SELECT * FROM blocked_ips ORDER BY ts DESC LIMIT 200",
                                   fetch="all") if include("blocked") else [],
                "tickets": sql("SELECT tickets.*,alerts.risk_score,alerts.source_status "
                               "FROM tickets LEFT JOIN alerts ON alerts.id=tickets.alert_id "
                               "ORDER BY tickets.ts DESC LIMIT 200",
                               fetch="all") if include("tickets") else [],
                "audit": sql("SELECT * FROM audit ORDER BY id DESC LIMIT 100",
                             fetch="all") if include("events") else [],
                "events": sql("SELECT * FROM events ORDER BY id DESC LIMIT 100",
                              fetch="all") if include("events", "logs") else [],
                "contracts": self.contracts() if include("contracts") else [],
                "lineage": self.lineage() if include("lineage") else [],
                "quality": self.quality_checks() if include("quality") else [],
                "metrics": self.run_metrics() if include("metrics") else {"pipelines": []},
                "registry": self.registry() if include("registry") else [],
                "feed": self.feed_state() if include("alerts") else {}}

    def run_detail(self, run_id):
        run = sql("SELECT * FROM runs WHERE id=?", (run_id,), "one")
        if not run:
            return None
        run["duration"] = _duration(run["started"], run["ended"])
        tasks = sql("SELECT * FROM task_runs WHERE run_id=? ORDER BY id",
                    (run_id,), "all")
        pipeline = self.pipelines.get(run["pipeline"])
        definition = None
        graph_warning = None
        if run.get("workflow_version") is not None:
            version_row = sql(
                "SELECT definition FROM workflow_versions "
                "WHERE pipeline=? AND version=?",
                (run["pipeline"], run["workflow_version"]), "one")
            if not version_row:
                graph_warning = f"Workflow version {run['workflow_version']} is missing. Showing recorded tasks."
            else:
                definition = json.loads(version_row["definition"])
        if definition is not None:
            depends = {
                task["name"]: task.get("depends_on") or []
                for task in definition.get("tasks", [])
            }
        elif pipeline and run.get("workflow_version") is None:
            graph_warning = "This older run uses dependencies from the current workflow definition."
            depends = {
                task.name: task.depends_on or []
                for task in pipeline.tasks
            }
        else:
            depends = {}
        for task in tasks:
            task["depends_on"] = depends.get(task["task"], [])
            task["task_type"] = self._task_type(run["pipeline"], task["task"])
            task["duration"] = _duration(task["started"], task["ended"])
            task["metrics"] = json.loads(task["metrics"]) if task.get("metrics") else {}
        if definition is not None:
            recorded = {task["task"] for task in tasks}
            status = "queued" if run["status"] in ("queued", "running", "paused", "stopping") else "not_started"
            tasks.extend({"task": name, "depends_on": dependencies, "status": status,
                          "attempt": 0, "metrics": {}}
                         for name, dependencies in depends.items() if name not in recorded)
        return {"run": run, "tasks": tasks, "graph_warning": graph_warning,
                "attempts": sql("SELECT * FROM task_attempts WHERE run_id=? "
                                "ORDER BY id", (run_id,), "all"),
                "logs": sql("SELECT * FROM logs WHERE run_id=? ORDER BY id",
                            (run_id,), "all")}


def _duration(start, end):
    try:
        a = datetime.fromisoformat(start)
        b = datetime.fromisoformat(end) if end else datetime.now(timezone.utc).replace(tzinfo=None)
        return int((b - a).total_seconds())
    except Exception:
        return None
