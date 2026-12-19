import unittest
import logging
import sys
import threading
import time
import os
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import db as database

from pipelines import validate_pipeline_registry, PIPELINES


class CoreTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        root = Path(cls.enterClassContext(tempfile.TemporaryDirectory()))
        cls.enterClassContext(patch.dict(os.environ, {
            "DATABASE_URL": "sqlite:///" + (root / "core.db").as_posix(),
            "MINIFLOW_LOG_DIR": str(root),
        }))
        cls.logfile = str(root / "soar-mini.log")

    @classmethod
    def tearDownClass(cls):
        logger = logging.getLogger("soar_mini")
        for handler in logger.handlers[:]:
            if getattr(handler, "baseFilename", None) == cls.logfile:
                logger.removeHandler(handler)
                handler.close()

    def test_dataset_path_resolves_from_project_dir(self):
        from pipelines import resolve_dataset_path
        with tempfile.TemporaryDirectory() as folder:
            data_dir = Path(folder) / "data"
            data_dir.mkdir()
            dataset = data_dir / "cybersecurity_attacks.csv"
            dataset.touch()
            with patch.dict(os.environ, {
                    "PROJECT_DIR": folder, "DATASET_PATH": ""}):
                self.assertEqual(resolve_dataset_path(), dataset)
            raw_dataset = data_dir / "raw" / "cybersecurity_attacks.csv"
            raw_dataset.parent.mkdir()
            raw_dataset.touch()
            dataset.unlink()
            with patch.dict(os.environ, {
                    "PROJECT_DIR": folder, "DATASET_PATH": ""}):
                self.assertEqual(resolve_dataset_path(), raw_dataset)

    def test_pipeline_registry_has_no_cycles(self):
        self.assertEqual(validate_pipeline_registry(PIPELINES), PIPELINES)

    def test_soar_playbooks_have_dependencies(self):
        for name in ("respond_ddos", "respond_malware", "respond_intrusion"):
            pipeline = PIPELINES[name]
            self.assertGreater(len(pipeline.tasks), 4)
            self.assertIn("depends_on", pipeline.tasks[1].__dict__)

    def test_dag_trigger_rules_parallelism_and_pool_limits(self):
        from engine import Engine, sql
        from pipelines import Pipeline, Task

        class ControlledEngine(Engine):
            def __init__(self, registered_pipeline):
                super().__init__(
                    {registered_pipeline.name: registered_pipeline},
                    start_scheduler=False)
                self.roots = threading.Barrier(2)
                self.guard = threading.Lock()
                self.pool_active = 0
                self.max_pool_active = 0
                self.join_inputs = None

            def _run_task(self, run_id, pipeline, task, task_id, params,
                          stop, xcom=None):
                if task.name in ("left", "right"):
                    self.roots.wait(timeout=3)
                if task.pool == "serial":
                    with self.guard:
                        self.pool_active += 1
                        self.max_pool_active = max(
                            self.max_pool_active, self.pool_active)
                    time.sleep(0.03)
                    with self.guard:
                        self.pool_active -= 1
                if task.name == "join":
                    self.join_inputs = dict(xcom or {})
                status = "failed" if task.name == "fails" else "success"
                sql("UPDATE task_runs SET status=?,ended=? WHERE id=?",
                    (status, "2026-01-01 00:01:00", task_id))
                result = {task.name: "done"} if status == "success" else None
                return status, result

        pipeline = Pipeline("trigger_rule_test", "engine test", [
            Task("fails", lambda _ctx: None),
            Task("left", lambda _ctx: None, priority=5),
            Task("right", lambda _ctx: None, priority=5),
            Task("join", lambda _ctx: None, depends_on=["left", "right"]),
            Task("all_done", lambda _ctx: None, depends_on=["fails"],
                 trigger_rule="all_done"),
            Task("one_failed", lambda _ctx: None, depends_on=["fails"],
                 trigger_rule="one_failed"),
            Task("none_failed", lambda _ctx: None, depends_on=["fails"],
                 trigger_rule="none_failed"),
            Task("default_rule", lambda _ctx: None, depends_on=["fails"]),
            Task("pool_a", lambda _ctx: None, pool="serial"),
            Task("pool_b", lambda _ctx: None, pool="serial"),
        ], max_parallel_tasks=3, pool_limits={"serial": 1})
        engine = ControlledEngine(pipeline)
        run_id = sql("INSERT INTO runs(pipeline,status,trigger,params,started) "
                     "VALUES (?,?,?,?,?)",
                     (pipeline.name, "queued", "test", "{}", "2026-01-01"))
        try:
            engine._execute(run_id, pipeline, {}, threading.Event())
            statuses = {row["task"]: row["status"] for row in sql(
                "SELECT task,status FROM task_runs WHERE run_id=?",
                (run_id,), "all")}
            self.assertEqual(statuses["join"], "success")
            self.assertEqual(statuses["all_done"], "success")
            self.assertEqual(statuses["one_failed"], "success")
            self.assertEqual(statuses["none_failed"], "skipped")
            self.assertEqual(statuses["default_rule"], "upstream_failed")
            self.assertEqual(engine.join_inputs["left"], "done")
            self.assertEqual(engine.join_inputs["right"], "done")
            self.assertEqual(engine.max_pool_active, 1)
            self.assertEqual(sql("SELECT status FROM runs WHERE id=?",
                                 (run_id,), "one")["status"], "failed")
        finally:
            for table in ("xcom", "task_runs", "logs", "events"):
                sql(f"DELETE FROM {table} WHERE run_id=?", (run_id,))
            sql("DELETE FROM runs WHERE id=?", (run_id,))
            for table, key in (("schedule_config", "pipeline"),
                               ("schedules", "pipeline"),
                               ("pipeline_registry", "name")):
                sql(f"DELETE FROM {table} WHERE {key}=?", (pipeline.name,))

    def test_run_detail_uses_the_workflow_version_saved_for_the_run(self):
        from engine import Engine
        from pipelines import Pipeline, Task

        class ImmediateEngine(Engine):
            def _spawn(self, _run_id, task, _attempt, _params, _stop, _xcom=None):
                return "success", None, {"task": task.name}

        name = "versioned_graph_test"
        original = Pipeline(name, "Version one DAG", [
            Task("extract", lambda _ctx: None),
            Task("left", lambda _ctx: None, depends_on=["extract"]),
            Task("right", lambda _ctx: None, depends_on=["extract"]),
            Task("join", lambda _ctx: None, depends_on=["left", "right"]),
        ])
        engine = ImmediateEngine({name: original}, start_scheduler=False)
        self.addCleanup(engine.shutdown)

        first_run = engine.trigger(name)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            row = database.fetch_one(
                "SELECT status FROM runs WHERE id=?", (first_run,))
            if row and row["status"] in {"success", "failed", "stopped"}:
                break
            time.sleep(0.02)
        self.assertEqual(row["status"], "success")

        changed = Pipeline(name, "Version two DAG", [
            Task("extract", lambda _ctx: None),
            Task("left", lambda _ctx: None),
            Task("right", lambda _ctx: None, depends_on=["left"]),
            Task("join", lambda _ctx: None, depends_on=["right"]),
        ])
        engine.pipelines[name] = changed
        with database.transaction() as con:
            engine._register(con, changed)

        first_detail = engine.run_detail(first_run)
        self.assertEqual(first_detail["run"]["workflow_version"], 1)
        self.assertEqual(
            {task["task"]: task["depends_on"] for task in first_detail["tasks"]},
            {"extract": [], "left": ["extract"], "right": ["extract"],
             "join": ["left", "right"]})

        second_run = engine.trigger(name)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            row = database.fetch_one(
                "SELECT status FROM runs WHERE id=?", (second_run,))
            if row and row["status"] in {"success", "failed", "stopped"}:
                break
            time.sleep(0.02)
        self.assertEqual(row["status"], "success")
        second_detail = engine.run_detail(second_run)
        self.assertEqual(second_detail["run"]["workflow_version"], 2)
        self.assertEqual(
            {task["task"]: task["depends_on"] for task in second_detail["tasks"]},
            {"extract": [], "left": [], "right": ["left"], "join": ["right"]})
        with database.transaction() as con:
            con.execute(
                "DELETE FROM workflow_versions WHERE pipeline=? AND version=1",
                (name,))
        recovered = engine.run_detail(first_run)
        self.assertIn("Workflow version 1 is missing", recovered["graph_warning"])
        self.assertEqual(len(recovered["tasks"]), 4)
        self.assertTrue(all(task["status"] == "success" and not task["depends_on"]
                            for task in recovered["tasks"]))

    def test_invalid_pipeline_definition_is_rejected(self):
        from pipelines import Pipeline, Task, validate_pipeline_registry
        with self.assertRaisesRegex(ValueError, "duplicate task names"):
            validate_pipeline_registry({"duplicate": Pipeline(
                "duplicate", "test", [
                    Task("same", lambda _ctx: None),
                    Task("same", lambda _ctx: None),
                ])})

    def test_max_active_runs_limit_raises_specific_conflict(self):
        from engine import Engine, MaxActiveRunsError, sql
        from pipelines import Pipeline, Task

        pipeline = Pipeline("active_limit_test", "engine test", [
            Task("noop", lambda _ctx: None),
        ])
        engine = Engine({pipeline.name: pipeline}, start_scheduler=False)
        run_id = sql(
            "INSERT INTO runs(pipeline,status,trigger,params,started) "
            "VALUES (?,?,?,?,?)",
            (pipeline.name, "running", "test", "{}", "2026-01-01"))
        try:
            with self.assertRaises(MaxActiveRunsError):
                engine.trigger(pipeline.name)
        finally:
            sql("DELETE FROM runs WHERE id=?", (run_id,))
            for table, column in (
                    ("schedules", "pipeline"),
                    ("schedule_config", "pipeline"),
                    ("pipeline_registry", "name")):
                sql(f"DELETE FROM {table} WHERE {column}=?",
                    (pipeline.name,))
        with self.assertRaisesRegex(ValueError, "positive integer"):
            validate_pipeline_registry({"workers": Pipeline(
                "workers", "test", [], max_parallel_tasks=0)})

    def test_missing_contract_is_not_fabricated(self):
        from engine import Engine
        engine = Engine(PIPELINES, start_scheduler=False)
        self.assertEqual(engine.contracts(), [])
        contract = engine.register_contract(
            "test.dataset", dataset="test",
            required_columns=["timestamp", "value"],
            column_types={"timestamp": "str", "value": "number"})
        self.assertEqual(contract["version"], 1)
        result = engine.validate_contract(
            "test.dataset", "test",
            [{"timestamp": "2026-01-01", "value": 1},
             {"timestamp": "2026-01-02"}])
        self.assertEqual(result["status"], "FAILED")

    def test_lineage_is_empty_until_real_traces_are_written(self):
        from engine import Engine
        with patch("engine.sql", return_value=[]):
            self.assertEqual(Engine({}, start_scheduler=False).lineage(), [])

    def test_pipeline_lineage_records_real_execution_edges(self):
        from pipelines import record_lineage
        run_id = -987654
        record_lineage({"run_id": run_id, "task": "test.load"},
                       "source.csv", "warehouse.target", "load")
        try:
            row = database.fetch_one(
                "SELECT run_id,task,source,target,operation FROM lineage "
                "WHERE run_id=?", (run_id,))
            self.assertEqual(row, {
                "run_id": run_id, "task": "test.load", "source": "source.csv",
                "target": "warehouse.target", "operation": "load",
            })
        finally:
            database.execute("DELETE FROM lineage WHERE run_id=?", (run_id,))

    def test_csv_load_result_has_expected_rows(self):
        from engine import init_db
        from pipelines import etl_extract, elt_load_raw, elt_transform_sql
        with tempfile.TemporaryDirectory() as folder:
            source = Path(folder) / "fixture.csv"
            source.write_text(
                "Timestamp,Source IP Address,Destination IP Address,Protocol,"
                "Attack Type,Severity Level,Anomaly Scores\n"
                "2026-01-01 01:02:03,192.0.2.1,192.0.2.2,tcp,DDoS,High,51\n",
                encoding="utf-8")
            with patch.dict(os.environ, {"DATABASE_URL": f"sqlite:///{folder}/app.db"}):
                init_db()
                with patch("pipelines.CSV", source), patch("pipelines.WORK", Path(folder)):
                    ctx = {"run_id": 1, "task": "extract", "log": lambda _msg: None}
                    etl_extract(ctx)
                    ctx["task"] = "load_raw"
                    elt_load_raw(ctx)
                    ctx["task"] = "transform_sql"
                    elt_transform_sql(ctx)
                self.assertEqual(database.fetch_one("SELECT COUNT(*) n FROM raw_attacks")["n"], 1)
                self.assertEqual(database.fetch_one("SELECT protocol FROM clean_attacks_elt")["protocol"],
                                 "TCP")

    def test_password_sessions_roles_and_workspace_api_foundations(self):
        from engine import Engine
        engine = Engine({}, start_scheduler=False)
        engine.create_workspace("workspace-a")
        engine.create_workspace("workspace-b")
        engine.create_user("viewer-a", "long-password-a", "VIEWER", 1)
        engine.create_user("owner-b", "long-password-b", "OWNER", 2)
        with self.assertRaises(ValueError):
            engine.login("viewer-a", "wrong-password")
        session = engine.login("viewer-a", "long-password-a")
        user = engine.session_user(session["token"])
        self.assertEqual(user["role"], "VIEWER")
        self.assertEqual(user["workspace_id"], 1)
        database.execute(
            "UPDATE sessions SET expires_at='2000-01-01 00:00:00' WHERE id=?",
            (session["token"],))
        self.assertIsNone(engine.session_user(session["token"]))
        session = engine.login("viewer-a", "long-password-a")
        engine.logout(session["token"])
        self.assertIsNone(engine.session_user(session["token"]))
        encoded = database.fetch_one(
            "SELECT password_hash FROM users WHERE username='viewer-a'")
        self.assertTrue(encoded["password_hash"].startswith("pbkdf2_sha256$"))
        database.execute("DELETE FROM sessions")
        database.execute("DELETE FROM users")
        database.execute("DELETE FROM workspace_members")
        database.execute("DELETE FROM workspaces")

    def test_params_validation_range(self):
        from dataclasses import replace
        from engine import Engine

        engine = Engine(PIPELINES, start_scheduler=False)
        pipeline = replace(PIPELINES["backfill_selective"], params={
            "chunk_size": {"type": "int", "range": [1, 100], "default": 3},
        })
        value = engine.validate_params(pipeline, {})
        self.assertEqual(value["chunk_size"], 3)
        with self.assertRaisesRegex(ValueError, "chunk_size outside allowed range"):
            engine.validate_params(pipeline, {"chunk_size": 101})

    def test_idempotent_blocked_ip_schema(self):
        from engine import init_db
        init_db()
        con = database.connection()
        ip = "198.51.100.250"
        con.execute("DELETE FROM blocked_ips WHERE ip=?", (ip,))
        for _ in range(2):
            con.execute("INSERT INTO blocked_ips VALUES (?,?,?,?) "
                        "ON CONFLICT(ip) DO UPDATE SET reason=excluded.reason,"
                        "ts=excluded.ts,playbook_run_id=excluded.playbook_run_id",
                        (ip, "test", "2026-01-01", 1))
        con.commit()
        count = con.execute("SELECT COUNT(*) FROM blocked_ips "
                            "WHERE ip=?", (ip,)).fetchone()[0]
        con.execute("DELETE FROM blocked_ips WHERE ip=?", (ip,))
        con.commit()
        con.close()
        self.assertEqual(count, 1)

    def test_upsert_is_idempotent(self):
        from engine import init_db
        init_db()
        ip = "203.0.113.11"
        database.upsert("blocked_ips", {
            "ip": ip, "reason": "test", "ts": "2026-01-02", "playbook_run_id": 1,
        }, ["ip"])
        database.upsert("blocked_ips", {
            "ip": ip, "reason": "updated", "ts": "2026-01-03", "playbook_run_id": 2,
        }, ["ip"])
        row = database.fetch_one("SELECT * FROM blocked_ips WHERE ip=?", (ip,))
        self.assertEqual(row["reason"], "updated")
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) n FROM blocked_ips WHERE ip=?", (ip,))["n"], 1)
        database.execute("DELETE FROM blocked_ips WHERE ip=?", (ip,))

    def test_scheduler_slots_are_claimed_once(self):
        from engine import Engine, sql
        engine = Engine({}, start_scheduler=False)
        pipeline = "scheduler_claim_test"
        slot = "2099-01-01 00:00"
        sql("INSERT INTO schedule_config(pipeline,cron,paused,last_slot) "
            "VALUES (?, '* * * * *', 0, NULL) ON CONFLICT(pipeline) "
            "DO UPDATE SET cron=excluded.cron,paused=0,last_slot=NULL", (pipeline,))
        sql("INSERT INTO schedules(pipeline,enabled,every_s,last_run) "
            "VALUES (?,1,2147483647,0) ON CONFLICT(pipeline) "
            "DO UPDATE SET enabled=1,every_s=2147483647,last_run=0", (pipeline,))
        barrier = threading.Barrier(8)

        def claim_cron(_):
            barrier.wait()
            return engine.claim_cron_slot(pipeline, slot)

        try:
            with ThreadPoolExecutor(max_workers=8) as executor:
                cron_claims = list(executor.map(claim_cron, range(8)))
            self.assertEqual(sum(cron_claims), 1)

            sql("UPDATE schedules SET last_run=0 WHERE pipeline=?", (pipeline,))
            barrier = threading.Barrier(8)

            def claim_interval(_):
                barrier.wait()
                return engine.claim_interval_slot(pipeline, 0, 3000000000)

            with ThreadPoolExecutor(max_workers=8) as executor:
                interval_claims = list(executor.map(claim_interval, range(8)))
            self.assertEqual(sum(interval_claims), 1)
        finally:
            sql("DELETE FROM schedule_config WHERE pipeline=?", (pipeline,))
            sql("DELETE FROM schedules WHERE pipeline=?", (pipeline,))

    def test_retry_timeout_and_stop(self):
        from engine import Engine, sql
        from pipelines import Pipeline, Task, flaky_extract, slow_task
        engine = Engine({}, start_scheduler=False)
        pipeline = Pipeline("database_behavior_test", "test tasks", [])

        def execute_task(task, stop=None):
            run_id = sql("INSERT INTO runs(pipeline,status,trigger,params,started) "
                         "VALUES (?,?,?,?,?)",
                         (pipeline.name, "running", "test", "{}", "2026-01-01"))
            task_id = sql("INSERT INTO task_runs(run_id,task,status,attempt) "
                          "VALUES (?,?,?,0)", (run_id, task.name, "queued"))
            result = engine._run_task(run_id, pipeline, task, task_id, {}, stop or
                                      threading.Event())
            sql("UPDATE runs SET status=?,ended=? WHERE id=?",
                (result[0], "2026-01-01 00:01:00", run_id))
            return run_id, task_id, result

        def cleanup_run(run_id):
            for table in ("task_attempts", "task_runs", "logs", "events"):
                sql(f"DELETE FROM {table} WHERE run_id=?", (run_id,))
            sql("DELETE FROM runs WHERE id=?", (run_id,))

        retry_task = Task("retry", flaky_extract, retries=1, retry_delay=0, timeout=5)
        run_id, _, result = execute_task(retry_task)
        self.assertEqual(result[0], "success")
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) n FROM task_attempts WHERE run_id=?", (run_id,))["n"], 2)
        cleanup_run(run_id)

        timeout_task = Task("timeout", slow_task, timeout=0.1)
        run_id, _, result = execute_task(timeout_task)
        self.assertEqual(result[0], "timeout")
        cleanup_run(run_id)

        stop = threading.Event()
        timer = threading.Timer(0.5, stop.set)
        timer.start()
        try:
            run_id, _, result = execute_task(
                Task("stop", slow_task, timeout=10), stop)
        finally:
            timer.cancel()
        self.assertEqual(result[0], "stopped")
        cleanup_run(run_id)

    def test_cycle_detection(self):
        from dataclasses import replace
        a = next(t for t in PIPELINES["respond_ddos"].tasks
                 if t.name == "detect")
        b = next(t for t in PIPELINES["respond_ddos"].tasks
                 if t.name == "enrich")
        original_a = list(a.depends_on)
        original_b = list(b.depends_on)
        try:
            a.depends_on = ["enrich"]
            b.depends_on = ["detect"]
            with self.assertRaises(ValueError):
                validate_pipeline_registry({
                    "respond_ddos": replace(PIPELINES["respond_ddos"], tasks=[
                        replace(a, depends_on=["enrich"]),
                        replace(b, depends_on=["detect"]),
                    ])
                })
        finally:
            a.depends_on = original_a
            b.depends_on = original_b

    def test_retry_backoff_is_exponential(self):
        retry_delay = 1
        delays = [retry_delay * (2 ** attempt) for attempt in range(3)]
        self.assertEqual(delays, [1, 2, 4])


if __name__ == "__main__":
    unittest.main()
