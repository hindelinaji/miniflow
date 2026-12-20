import csv
import io
import json
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import db
import generic_data
import server
import streaming
from engine import Engine, MaxActiveRunsError, RecoveryConflictError
from pipelines import PIPELINES, COLS
from seed import seed
from stream_progress import CONTINUE, FULL_RERUN, REPLAY, RESUME
from tools.migrate_sqlite_to_postgres import migrate

TERMINAL = {"success", "failed", "stopped"}


def create_v1_schema(connection):
    schema = Path(__file__).resolve().parents[1] / "schema" / "sqlite.sql"
    connection.executescript(schema.read_text(encoding="utf-8"))
    db._upgrade_v1(connection, postgres=False)
    connection.execute("INSERT INTO schema_migrations(version,applied_at) VALUES (1,CURRENT_TIMESTAMP)")


def fixture(path):
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(COLS)
        writer.writerows([
            ["2026-01-01 01:20:00", "192.0.2.1", "192.0.2.2", "tcp", "DDoS", "High", 95],
            ["2026-01-02 03:45:00", "192.0.2.3", "192.0.2.2", "udp", "Malware", "Medium", 62],
            ["2026-01-02 04:00:00", "192.0.2.4", "192.0.2.2", "tcp", "Intrusion", "Low", 7],
        ])


def wait_until(condition, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = condition()
        if value:
            return value
        time.sleep(0.08)
    raise AssertionError("Expected state was not reached before timeout")


def wait_run(run_id):
    def finished():
        row = db.fetch_one("SELECT * FROM runs WHERE id=?", (run_id,))
        return row if row and row["status"] in TERMINAL else None
    try:
        return wait_until(finished)
    except AssertionError as exc:
        states = db.fetch_all("SELECT task,status,error FROM task_runs WHERE run_id=?", (run_id,))
        raise AssertionError(f"Run {run_id} did not finish. Tasks: {states}") from exc


class UpgradeTests(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(folder)
        self.csv = self.root / "fixture.csv"
        fixture(self.csv)
        self.enterContext(patch.dict(os.environ, {
            "DATABASE_URL": "sqlite:///" + (self.root / "test.db").as_posix(),
            "WAREHOUSE_DATABASE_URL": "sqlite:///" + (self.root / "warehouse.db").as_posix(),
            "ASSETS_DATABASE_URL": "sqlite:///" + (self.root / "assets.db").as_posix(),
            "PROJECT_DIR": folder, "DATASET_PATH": str(self.csv),
            "DATA_UPLOAD_DIR": str(self.root / "uploads"),
        }))
        self.enterContext(patch.object(generic_data, "UPLOAD_DIR", self.root / "uploads"))
        self.engine = Engine(PIPELINES, start_scheduler=False)
        self.addCleanup(self.engine.shutdown)

    def test_etl_elt_backfill_and_reprocessing_use_dags_and_isolated_staging(self):
        first = self.engine.trigger("etl_cyber")
        self.assertEqual(wait_run(first)["status"], "success")
        second = self.engine.trigger("etl_cyber")
        self.assertEqual(wait_run(second)["status"], "success")
        lineage = db.fetch_all("SELECT run_id,source,target FROM lineage WHERE run_id IN (?,?)", (first, second))
        self.assertEqual(len({row["target"] for row in lineage if row["target"].endswith("raw.csv")}), 2)
        self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM clean_attacks", database="warehouse")["n"], 3)
        elt = self.engine.trigger("elt_cyber")
        self.assertEqual(wait_run(elt)["status"], "success")
        self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM clean_attacks_elt")["n"], 3)
        backfill = self.engine.trigger("backfill_range", params={"start": "2026-01-01", "end": "2026-01-02"})
        self.assertEqual(wait_run(backfill)["status"], "success")
        repair = self.engine.trigger("reprocess_errors")
        self.assertEqual(wait_run(repair)["status"], "success")
        self.assertEqual(db.fetch_one("SELECT SUM(nb) AS n FROM daily_attacks", database="warehouse")["n"], 3)

    def test_etl_and_elt_quarantine_rejected_rows_and_publish_valid_rows(self):
        with self.csv.open("a", newline="", encoding="utf-8") as source:
            csv.writer(source).writerows([
                ["bad-time", "192.0.2.5", "192.0.2.2", "tcp", "DDoS", "High", 60],
                ["2026-01-03", "192.0.2.6", "192.0.2.2", "udp", "Malware", "High", "inf"],
                ["2026-01-03", "192.0.2.7"],
                ["2026-01-03T04:00:00+02:00", "192.0.2.8", "192.0.2.2", "udp", "Malware", "High", 22],
            ])
        params = {"error_policy": "continue", "quality": {"allowed": {"severity": ["High", "Medium"]}}}
        for pipeline, task, table, role in (
            ("etl_cyber", "transform", "clean_attacks", "warehouse"),
            ("elt_cyber", "load_raw", "clean_attacks_elt", "main"),
        ):
            with self.subTest(pipeline=pipeline):
                run_id = self.engine.trigger(pipeline, params=params)
                self.assertEqual(wait_run(run_id)["status"], "success")
                quality_task = next(row for row in self.engine.run_detail(run_id)["tasks"]
                                    if row["task"] == task)
                self.assertEqual(quality_task["metrics"], {
                    "processed": 7, "successful": 3, "failed": 4, "skipped": 0,
                })
                rejects = db.fetch_all("SELECT row_number,error FROM record_errors WHERE run_id=? "
                                       "ORDER BY row_number", (run_id,))
                self.assertEqual([r["row_number"] for r in rejects], [3, 4, 5, 6])
                self.assertIn("Expected 7 columns", rejects[-1]["error"])
                self.assertEqual(db.fetch_one("SELECT status FROM data_quality WHERE run_id=?", (run_id,))[
                    "status"], "warning")
                rows = db.fetch_all(f"SELECT ts,hour FROM {table} ORDER BY ts", database=role)
                self.assertEqual(len(rows), 3)
                self.assertEqual(rows[-1], {"ts": "2026-01-03 02:00:00", "hour": 2})

    def test_etl_and_elt_default_policy_stops_before_publishing(self):
        with self.csv.open("a", newline="", encoding="utf-8") as source:
            csv.writer(source).writerow(["bad-time", "192.0.2.5", "192.0.2.2", "tcp", "DDoS", "High", 60])
        for pipeline, blocked_task in (("etl_cyber", "load"), ("elt_cyber", "transform_sql")):
            with self.subTest(pipeline=pipeline):
                run_id = self.engine.trigger(pipeline)
                self.assertEqual(wait_run(run_id)["status"], "failed")
                tasks = {row["task"]: row["status"] for row in self.engine.run_detail(run_id)["tasks"]}
                self.assertEqual(tasks[blocked_task], "upstream_failed")
                reject = db.fetch_one("SELECT row_number,error FROM record_errors WHERE run_id=?", (run_id,))
                self.assertEqual(reject, {"row_number": 4, "error": "Timestamp is invalid"})
                self.assertEqual(db.fetch_one("SELECT status FROM data_quality WHERE run_id=?", (run_id,))[
                    "status"], "failed")
        self.assertFalse((self.root / "warehouse.db").exists())
        self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM raw_attacks")["n"], 0)

    def test_stream_micro_batch_pause_resume_stop_and_checkpoint_recovery(self):
        micro = self.engine.trigger("stream_cyber", params={"limit": 4, "batch_size": 3, "interval": 0.05})
        self.assertEqual(wait_run(micro)["status"], "success")
        self.assertEqual(self.engine.stream_state()["consumer_offset"], 4)
        self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM stream_events")["n"], 4)
        self.assertGreater(db.fetch_one("SELECT COUNT(*) AS n FROM alerts")["n"], 0)
        continuous = self.engine.trigger("stream_cyber", params={"interval": 0.12})
        wait_until(lambda: self.engine.stream_state()["consumer_offset"] > 4)
        with self.assertRaises(MaxActiveRunsError):
            self.engine.trigger("stream_cyber")
        self.engine.set_stream_paused("stream_cyber", True)
        time.sleep(0.25)
        offset = self.engine.stream_state()["consumer_offset"]
        time.sleep(0.2)
        self.assertEqual(self.engine.stream_state()["consumer_offset"], offset)
        self.engine.set_stream_paused("stream_cyber", False)
        wait_until(lambda: self.engine.stream_state()["consumer_offset"] > offset)
        self.assertTrue(self.engine.stop(continuous))
        self.assertEqual(wait_run(continuous)["status"], "stopped")
        saved = self.engine.stream_state()["consumer_offset"]
        restarted = Engine(PIPELINES, start_scheduler=False)
        self.addCleanup(restarted.shutdown)
        self.assertEqual(restarted.stream_state()["consumer_offset"], saved)
        run_id = restarted.trigger("stream_cyber", params={"limit": 2, "interval": 0.05})
        self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(restarted.stream_state()["producer_offset"], saved + 2)

    def test_stream_replays_an_uploaded_csv_dataset(self):
        uploaded, _ = generic_data.create_uploaded_dataset(
            "uploaded-stream.csv",
            ("Timestamp,Source IP Address,Destination IP Address,Protocol,Attack Type,"
             "Severity Level,Anomaly Scores\n"
             "2026-01-03T00:00:00Z,192.0.2.30,192.0.2.40,TCP,Intrusion,High,91\n").encode(),
            "csv")
        run_id = self.engine.trigger("stream_cyber", params={
            "dataset_id": uploaded["id"], "limit": 1, "batch_size": 1, "interval": 0.05})
        self.assertEqual(wait_run(run_id)["status"], "success")
        detail = self.engine.run_detail(run_id)
        self.assertEqual(json.loads(detail["run"]["params"])["dataset_id"], uploaded["id"])
        self.assertEqual(db.fetch_one(
            "SELECT src_ip FROM stream_events WHERE run_id=?", (run_id,)),
            {"src_ip": "192.0.2.30"})

    def test_stream_failed_state_and_restart_after_interruption(self):
        self.csv.write_text("bad_header\nnot an event\n", encoding="utf-8")
        run_id = self.engine.trigger("stream_cyber", params={"limit": 1})
        self.assertEqual(wait_run(run_id)["status"], "failed")
        self.assertIn("missing required columns", self.engine.stream_state()["error"])
        self.assertEqual(self.engine.stream_state()["health"], "unhealthy")
        fixture(self.csv)
        old = db.execute("INSERT INTO runs(pipeline,status,trigger,params,category) "
                         "VALUES ('stream_cyber','running','test',?,'stream')",
                         (json.dumps({"auto_restart": True, "interval": .1}),))["lastrowid"]
        restarted = Engine(PIPELINES)
        self.addCleanup(restarted.shutdown)
        wait_until(lambda: restarted.stream_state()["consumer_offset"] > 0)
        self.assertEqual(wait_run(old)["status"], "failed")
        self.assertNotEqual(restarted.stream_state()["run_id"], old)
        self.assertEqual(restarted.stream_state()["mode"], RESUME)
        self.assertTrue(restarted.stop(restarted.stream_state()["run_id"]))

    def test_builtin_and_custom_main_stream_run_independently(self):
        self.engine.configure_pipeline("main", "stream_cyber", {})
        builtin = self.engine.trigger("stream_cyber", params={"limit": 4, "interval": 0.15})
        custom = self.engine.trigger("main", params={"limit": 7, "interval": 0.15})
        self.assertNotEqual(builtin, custom)
        for run_id in (builtin, custom):
            self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(self.engine.stream_state()["offset"], 4)
        self.assertEqual(self.engine.stream_state("main")["offset"], 7)
        events = db.fetch_all("SELECT stream_key,COUNT(*) AS n,MIN(source_offset) AS first,"
                              "MAX(source_offset) AS last FROM stream_events GROUP BY stream_key")
        self.assertEqual({e["stream_key"]: (e["first"], e["last"], e["n"]) for e in events},
                         {"stream:stream_cyber": (1, 4, 4), "stream:main": (1, 7, 7)})
        restarted = Engine(PIPELINES, start_scheduler=False)
        self.addCleanup(restarted.shutdown)
        self.assertEqual(restarted.stream_state()["offset"], 4)
        self.assertEqual(restarted.stream_state("main")["offset"], 7)

    def test_resume_interrupted_finite_stream_processes_only_remaining_records(self):
        original = self.engine.trigger("stream_cyber", params={"limit": 2, "interval": 0.05})
        self.assertEqual(wait_run(original)["status"], "success")
        # Simulate a crash after two of five requested records were committed.
        previous = self.engine.run_detail(original)["run"]
        params = {**json.loads(previous["params"]), "limit": 5}
        db.execute("UPDATE runs SET status='running',params=?,ended=NULL WHERE id=?",
                   (json.dumps(params), original))
        restarted = Engine(PIPELINES, start_scheduler=False)
        self.addCleanup(restarted.shutdown)
        self.assertEqual(wait_run(original)["interrupted"], 1)
        different_source = self.root / "different.csv"
        fixture(different_source)
        with patch.dict(os.environ, {"DATASET_PATH": str(different_source)}):
            with self.assertRaisesRegex(ValueError, "source changed"):
                restarted.retry_execution(original, resume=True)
        self.assertEqual(restarted.stream_state()["run_id"], original)
        result = restarted.retry_execution(original, resume=True)
        self.assertEqual(result["mode"], RESUME)
        new_run = wait_run(result["run_id"])
        self.assertEqual(new_run["status"], "success")
        self.assertEqual(new_run["source_run_id"], original)
        self.assertEqual(new_run["start_offset"], 2)
        self.assertEqual(json.loads(new_run["params"])["limit"], 3)
        self.assertEqual(restarted.stream_state()["offset"], 5)
        with self.assertRaises(RecoveryConflictError):
            restarted.retry_execution(original, resume=True)

    def test_silence_health_respects_interval_pause_stop_and_failure(self):
        self.engine.configure_pipeline("fast", "stream_cyber", {})
        self.engine.configure_pipeline("slow", "stream_cyber", {})
        self.assertEqual(self.engine.stream_state("slow")["health"], "idle")
        now_at = datetime.now(timezone.utc)
        started = (now_at - timedelta(seconds=90)).strftime("%Y-%m-%d %H:%M:%S")
        for name, interval in (("fast", 2), ("slow", 120)):
            db.execute("INSERT INTO runs(pipeline,status,trigger,params,started,category) "
                       "VALUES (?,'running','fixture',?,?,'stream')",
                       (name, json.dumps({"interval": interval}), started))
        self.assertEqual(self.engine.stream_state("slow")["health"], "starting")
        self.engine.evaluate_alert_rules(as_of=now_at)
        self.engine.evaluate_alert_rules(as_of=now_at)
        self.assertEqual(self.engine.stream_state("fast")["health"], "unhealthy")
        reports = db.fetch_all("SELECT r.pipeline FROM stream_silence_reports s JOIN runs r ON r.id=s.run_id")
        self.assertEqual(reports, [{"pipeline": "fast"}])
        self.engine.set_stream_paused("fast", True)
        self.assertEqual(self.engine.stream_state("fast")["health"], "paused")
        self.engine.evaluate_alert_rules(as_of=now_at + timedelta(seconds=5))
        self.engine.set_stream_paused("fast", False)
        self.assertEqual(self.engine.stream_state("fast")["health"], "starting")
        db.execute("UPDATE runs SET status='stopped' WHERE pipeline='fast'")
        self.assertEqual(self.engine.stream_state("fast")["health"], "stopped")
        db.execute("UPDATE runs SET status='success' WHERE pipeline='slow'")
        self.assertEqual(self.engine.stream_state("slow")["health"], "completed")
        self.engine.evaluate_alert_rules(as_of=now_at + timedelta(hours=1))
        self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM stream_silence_reports")["n"], 1)

    def test_identity_upsert_and_partial_failure_history(self):
        original = [{"identity": "a", "score": 10}, {"identity": "b", "score": "bad"}]
        dataset, _ = generic_data.create_uploaded_dataset("test.json", json.dumps(original).encode(), "json")
        dataset_id = dataset["id"]
        generic_data.save_mapping(dataset_id, {"timestamp": None, "source": None,
                                  "category": None, "score": "score"}, ["identity"])
        run_id = self.engine.trigger("generic_ingest", params={"dataset_id": dataset_id, "error_policy": "continue"})
        self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(generic_data.get_dataset(dataset_id)["status"], "partial")
        summary = generic_data.ingestion_history(dataset_id)[0]
        self.assertEqual((summary["processed"], summary["successful"], summary["failed"]), (2, 1, 1))
        self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM record_errors WHERE run_id=?", (run_id,))["n"], 1)
        current = generic_data.get_dataset(dataset_id)
        Path(current["source_uri"]).write_text(json.dumps([{"identity": "a", "score": 99}]), encoding="utf-8")
        new_run = self.engine.trigger("generic_ingest", params={"dataset_id": dataset_id})
        self.assertEqual(wait_run(new_run)["status"], "success")
        records = generic_data.dataset_records(dataset_id)
        self.assertEqual([record["score"] for record in records], [99.0])
        generic_data.save_mapping(dataset_id, {key: None for key in generic_data.MAPPING_FIELDS})
        retry = self.engine.trigger("generic_ingest", params={
            "dataset_id": dataset_id, "retry_errors_from": run_id,
        })
        self.assertEqual(wait_run(retry)["status"], "success")
        self.assertEqual(generic_data.ingestion_history(dataset_id)[0]["processed"], 1)
        self.assertEqual({row["payload"]["identity"] for row in generic_data.dataset_records(dataset_id)},
                         {"a", "b"})

    def test_database_ingestion_and_real_http_stream_rerun_and_csv(self):
        with patch("seed.ROOT", self.root):
            seed()
        dataset, preview = generic_data.create_database_dataset("Machines", "assets.company_machines")
        self.assertGreater(len(preview), 0)
        run_id = self.engine.trigger("generic_ingest", params={"dataset_id": dataset["id"]})
        self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(generic_data.get_dataset(dataset["id"])["row_count"], len(preview))
        with ThreadingHTTPServer(("127.0.0.1", 0), server.Handler) as httpd:
            worker = threading.Thread(target=httpd.serve_forever, daemon=True)
            worker.start()
            try:
                with patch.object(server, "ENGINE", self.engine):
                    url = f"http://127.0.0.1:{httpd.server_port}"
                    start = Request(url+"/api/streams/start", json.dumps({"params": {"limit": 1}}).encode())
                    with urlopen(start, timeout=5) as response:
                        stream_id = json.load(response)["run_id"]
                    self.assertEqual(wait_run(stream_id)["status"], "success")
                    with urlopen(url+"/api/streams", timeout=5) as response:
                        self.assertEqual(json.load(response)["consumer_offset"], 1)
                    rerun = Request(url+"/api/runs/rerun", json.dumps({"run_id": stream_id}).encode())
                    with urlopen(rerun, timeout=5) as response:
                        result = json.load(response)
                    self.assertEqual(result["mode"], CONTINUE)
                    self.assertEqual(wait_run(result["run_id"])["status"], "success")
                    self.assertEqual(self.engine.stream_state()["offset"], 2)
                    replay = url+"/api/streams/replay"
                    with self.assertRaises(HTTPError) as unconfirmed:
                        urlopen(Request(replay, b'{"params":{"limit":1}}'), timeout=5)
                    self.assertEqual(unconfirmed.exception.code, 400)
                    unconfirmed.exception.close()
                    self.assertEqual(self.engine.stream_state()["offset"], 2)
                    with urlopen(Request(replay, b'{"confirm":true,"params":{"limit":1}}'), timeout=5) as response:
                        replayed = json.load(response)
                    self.assertEqual(replayed["mode"], REPLAY)
                    replayed_run = wait_run(replayed["run_id"])
                    self.assertEqual((replayed_run["status"], replayed_run["start_offset"]), ("success", 0))
                    self.assertEqual(self.engine.stream_state()["offset"], 1)
                    archived = db.fetch_one("SELECT generation,consumer_offset FROM stream_progress_history")
                    self.assertEqual(archived, {"generation": 1, "consumer_offset": 2})
                    self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM stream_events")["n"], 3)
                    with urlopen(url+"/api/export/runs", timeout=5) as response:
                        rows = list(csv.DictReader(io.StringIO(response.read().decode())))
                    self.assertEqual(rows[0]["pipeline"], "stream_cyber")
                    with self.assertRaises(HTTPError) as error:
                        urlopen(Request(url+"/api/trigger", b"{}", headers={"Origin": "http://example.invalid"}))
                    self.assertEqual(error.exception.code, 403)
                    error.exception.close()
            finally:
                httpd.shutdown()
                worker.join(5)

    def test_playbook_failure_and_cancellation_release_alert(self):
        self.engine.chaos[("respond_intrusion", "create_ticket")] = {"timeout": True}
        for stopped in (False, True):
            alert_id = self.engine.create_alert({
                "ts": f"2026-02-01 00:00:0{int(stopped)}", "src_ip": "192.0.2.1",
                "dst_ip": "192.0.2.2", "attack_type": "Intrusion", "severity": "High", "anomaly": 100})
            run_id = self.engine.run_playbook("respond_intrusion", alert_id, threshold=0)
            if stopped:
                self.engine.stop(run_id)
            expected = "stopped" if stopped else "failed"
            self.assertEqual(wait_run(run_id)["status"], expected)
            alert = db.fetch_one("SELECT status FROM alerts WHERE id=?", (alert_id,))
            self.assertEqual(alert["status"], "response_" + expected)
        self.assertIsNotNone(db.fetch_one("SELECT * FROM notifications"))
        self.assertIsNotNone(db.fetch_one("SELECT * FROM blocked_ips"))

    def test_successful_alert_dispatch_and_quality_workflow(self):
        alert_id = self.engine.create_alert({
            "ts": "2026-02-01 00:00:00", "src_ip": "192.0.2.1", "dst_ip": "192.0.2.2",
            "attack_type": "DDoS", "severity": "High", "anomaly": 100,
        })
        run_id = self.engine.dispatch_alert(alert_id)
        self.assertIsNotNone(run_id)
        self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(db.fetch_one("SELECT status FROM alerts WHERE id=?", (alert_id,))["status"],
                         "resolved")
        self.assertIsNotNone(db.fetch_one("SELECT id FROM tickets WHERE alert_id=?", (alert_id,)))
        playbook_rerun = self.engine.retry_execution(run_id)
        self.assertEqual(playbook_rerun["mode"], FULL_RERUN)
        self.assertEqual(wait_run(playbook_rerun["run_id"])["status"], "success")
        quality_id = self.engine.trigger("data_quality_demo")
        self.assertEqual(wait_run(quality_id)["status"], "success")
        quality = db.fetch_all("SELECT status FROM data_quality WHERE run_id=?", (quality_id,))
        self.assertEqual([check["status"] for check in quality], ["success", "success"])
        rerun = self.engine.retry_execution(quality_id)
        self.assertEqual(rerun["mode"], FULL_RERUN)
        self.assertEqual(wait_run(rerun["run_id"])["source_run_id"], quality_id)
        with self.assertRaises(RecoveryConflictError):
            self.engine.retry_execution(quality_id, resume=True)

    def test_simulated_alert_imports_source_status_severity_and_risk(self):
        source = self.root / "alert-fields.csv"
        source.write_text(
            "src_ip,dst_ip,attack_type,severity,anomaly_score,risk_score,status\n"
            "192.0.2.10,198.51.100.10,Intrusion,high,72,88.5,observed\n",
            encoding="utf-8")
        with patch.object(server, "CSV", source), patch.object(server, "ENGINE", self.engine):
            alert_id = server.simulate_attack()

        alert = db.fetch_one(
            "SELECT severity,risk_score,source_status,status FROM alerts WHERE id=?",
            (alert_id,))
        self.assertEqual(alert, {
            "severity": "High", "risk_score": 88.5,
            "source_status": "observed", "status": "new",
        })
        db.execute(
            "INSERT INTO tickets(alert_id,title,severity,status,ts) VALUES (?,?,?,?,?)",
            (alert_id, "Imported alert", "High", "open", db.utc_now()))
        ticket = self.engine.state("tickets")["tickets"][0]
        self.assertEqual((ticket["risk_score"], ticket["source_status"]),
                         (88.5, "observed"))

    def test_stream_import_accepts_source_status_and_risk_aliases(self):
        values = streaming.event_values({
            "Source IP Address": "192.0.2.11",
            "Destination IP Address": "198.51.100.11",
            "Attack Type": "Malware",
            "Severity Level": "medium",
            "Anomaly Scores": "34.5",
            "Risk Score": "61",
            "Status": "investigating",
        })
        self.assertEqual(values, {
            "src_ip": "192.0.2.11", "dst_ip": "198.51.100.11",
            "attack_type": "Malware", "severity": "Medium", "anomaly": 34.5,
            "risk_score": 61.0, "source_status": "investigating",
        })
        risk_only = streaming.event_values({
            "src_ip": "192.0.2.13", "dst_ip": "198.51.100.13",
            "attack_type": "DDoS", "severity": "critical", "risk": "92",
        })
        self.assertEqual((risk_only["severity"], risk_only["anomaly"],
                          risk_only["risk_score"]), ("Critical", 0.0, 92.0))

    def test_stream_replay_persists_imported_status_and_risk(self):
        self.csv.write_text(
            "src_ip,dst_ip,attack_type,severity,risk_score,status\n"
            "192.0.2.12,198.51.100.12,Intrusion,high,88.5,review\n",
            encoding="utf-8")
        run_id = self.engine.trigger(
            "stream_cyber",
            params={"limit": 1, "batch_size": 1, "alert_mode": "all"})
        self.assertEqual(wait_run(run_id)["status"], "success")
        alert = db.fetch_one(
            "SELECT severity,risk_score,source_status,status FROM alerts")
        self.assertEqual(alert, {
            "severity": "High", "risk_score": 88.5,
            "source_status": "review", "status": "new",
        })

    def test_cron_validation_and_saved_template_defaults(self):
        self.engine.configure_pipeline("replay_batch", "stream_cyber", {"limit": 2},
                                       {"stream_consumer": {"priority": 20, "timeout": 10}})
        self.engine.set_schedule("replay_batch", True, cron="0/10 * * * 4-6")
        self.assertTrue(self.engine.cron_matches("0/10 * * * 4-6", datetime(2026, 12, 18, 12, 10, tzinfo=timezone.utc)))
        self.assertFalse(self.engine.cron_matches("*/0 * * * *"))
        with self.assertRaisesRegex(ValueError, "catchup"):
            self.engine.set_schedule("replay_batch", True, catchup=True)
        with self.assertRaisesRegex(ValueError, "start and end dates"):
            self.engine.set_schedule("replay_batch", True, start_date="2999-01-01")
        replacement = Engine(PIPELINES, start_scheduler=False)
        self.addCleanup(replacement.shutdown)
        task = replacement.pipelines["replay_batch"].tasks[0]
        self.assertEqual((task.priority, task.timeout), (20, 10))
        run_id = replacement.trigger("replay_batch")
        self.assertEqual(wait_run(run_id)["status"], "success")
        self.assertEqual(replacement.stream_state("replay_batch")["offset"], 2)
        self.assertEqual(replacement.stream_state()["offset"], 0)
        replacement.set_schedule("replay_batch", True, every_s=60, cron="")
        db.execute("UPDATE schedules SET last_run=0 WHERE pipeline='replay_batch'")
        replacement._schedule_due()
        next_run = replacement.stream_state("replay_batch")["run_id"]
        self.assertGreater(next_run, run_id)
        self.assertEqual(wait_run(next_run)["trigger"], "schedule")

    def test_rerun_preserves_declared_parameters_and_internal_lineage(self):
        original = self.engine.trigger("stream_cyber", params={"limit": 1, "interval": .05})
        previous = wait_run(original)
        self.assertEqual(previous["status"], "success")
        db.execute("UPDATE runs SET params=? WHERE id=?", (
            json.dumps({**json.loads(previous["params"]), "legacy_typo": True, "rerun_of": -1}),
            original))
        target = original
        for offset in (1, 2):
            result = self.engine.retry_execution(target)
            current = wait_run(result["run_id"])
            params = json.loads(current["params"])
            self.assertEqual(current["status"], "success")
            self.assertEqual(current["start_offset"], offset)
            self.assertEqual(current["source_run_id"], target)
            self.assertEqual(params["rerun_of"], target)
            self.assertEqual(params["limit"], 1)
            self.assertNotIn("legacy_typo", params)
            target = result["run_id"]

    def test_upgrade_from_legacy_sqlite_preserves_records(self):
        for marked in (False, True):
            with self.subTest(version_one_marker=marked):
                legacy = self.root / f"legacy-{marked}.db"
                with closing(sqlite3.connect(legacy)) as connection:
                    connection.executescript("""
                        CREATE TABLE runs(id INTEGER PRIMARY KEY, pipeline TEXT, status TEXT,
                                          trigger TEXT, params TEXT, started TEXT, ended TEXT);
                        INSERT INTO runs VALUES (3,'legacy','success','manual','{}','2026-01-01',NULL);
                    """)
                    if marked:
                        connection.executescript("""
                            CREATE TABLE schema_migrations(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL);
                            INSERT INTO schema_migrations VALUES (1,CURRENT_TIMESTAMP);
                        """)
                with patch.dict(os.environ, {"DATABASE_URL": "sqlite:///" + legacy.as_posix()}):
                    db.initialize_schema()
                    db.initialize_schema()
                    self.assertEqual(db.fetch_one("SELECT pipeline FROM runs WHERE id=3")["pipeline"], "legacy")
                    self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM datasets")["n"], 0)
                    self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM kafka_events")["n"], 0)
                    self.assertEqual(db.fetch_all("SELECT version FROM schema_migrations ORDER BY version"),
                                     [{"version": 1}, {"version": 2}, {"version": 3},
                                              {"version": 4}, {"version": 5}, {"version": 6},
                                              {"version": 7}, {"version": 8}])

    def test_v6_upgrade_adds_source_fields_to_existing_alert_tables(self):
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.executescript(
                "CREATE TABLE alerts(id INTEGER PRIMARY KEY);"
                "CREATE TABLE stream_events(id INTEGER PRIMARY KEY);")
            db._upgrade_v6(connection, postgres=False)
            alert_columns = {row[1] for row in connection.execute("PRAGMA table_info(alerts)")}
            event_columns = {row[1] for row in connection.execute(
                "PRAGMA table_info(stream_events)")}
        self.assertIn("source_status", alert_columns)
        self.assertTrue({"risk_score", "source_status"}.issubset(event_columns))

    def test_v7_upgrade_backfills_risk_from_existing_anomaly_scores(self):
        with closing(sqlite3.connect(":memory:")) as connection:
            connection.row_factory = sqlite3.Row
            connection.execute(
                "CREATE TABLE alerts(id INTEGER PRIMARY KEY,severity TEXT,"
                "anomaly REAL,risk_score REAL)")
            connection.executemany(
                "INSERT INTO alerts(id,severity,anomaly,risk_score) VALUES (?,?,?,?)",
                [(1, "Medium", 40, None), (2, "High", 10, 77), (3, "Low", None, None)])
            db._upgrade_v7(connection)
            rows = connection.execute(
                "SELECT id,risk_score FROM alerts ORDER BY id").fetchall()
        self.assertEqual([(row["id"], row["risk_score"]) for row in rows],
                         [(1, 34.0), (2, 77.0), (3, None)])

    def test_database_runtime_lock_rejects_a_second_owner(self):
        with db.runtime_lock(), self.assertRaisesRegex(RuntimeError, "Another MiniFlow"):
            with db.runtime_lock():
                self.fail("Both owners acquired the same database lock")

    def test_legacy_checkpoint_upgrade_preserves_offset_or_blocks_mixed_ownership(self):
        for scenario in ("valid", "mixed", "invalid"):
            with self.subTest(scenario=scenario):
                legacy = self.root / f"checkpoints-{scenario}.db"
                with closing(db.sqlite_connection(legacy)) as connection:
                    create_v1_schema(connection)
                    connection.execute("INSERT INTO stream_checkpoint(key,producer_offset,consumer_offset)"
                                       " VALUES ('main',?,10)", (5 if scenario == "invalid" else 12,))
                    if scenario == "mixed":
                        connection.execute("INSERT INTO runs(id,pipeline,status) VALUES (1,'main','success')")
                        connection.execute("INSERT INTO stream_events(id,stream_key,source_offset,run_id) "
                                           "VALUES (3,'main',3,1)")
                    connection.commit()
                with patch.dict(os.environ, {"DATABASE_URL": "sqlite:///" + legacy.as_posix()}):
                    db.initialize_schema()
                    db.initialize_schema()
                    self.assertEqual(db.fetch_one("SELECT consumer_offset FROM stream_checkpoint WHERE key='main'")[
                        "consumer_offset"], 10)
                    upgraded = Engine(PIPELINES, start_scheduler=False)
                    try:
                        if scenario == "mixed":
                            upgraded.configure_pipeline("main", "stream_cyber", {})
                            self.assertTrue(upgraded.stream_state("main")["migration_blocked"])
                            with self.assertRaisesRegex(ValueError, "mixed ownership"):
                                upgraded.trigger("stream_cyber", params={"limit": 1})
                            run_id = upgraded.trigger("stream_cyber", params={"limit": 1}, mode=REPLAY)
                            self.assertEqual(wait_run(run_id)["status"], "success")
                            self.assertEqual(upgraded.stream_state()["offset"], 1)
                            self.assertTrue(upgraded.stream_state("main")["migration_blocked"])
                            self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM stream_events")["n"], 2)
                        elif scenario == "invalid":
                            self.assertEqual(upgraded.stream_state()["health"], "needs_replay")
                            with self.assertRaisesRegex(ValueError, "invalid offsets"):
                                upgraded.trigger("stream_cyber")
                        else:
                            self.assertEqual(upgraded.stream_state()["offset"], 10)
                            run_id = upgraded.trigger("stream_cyber", params={"limit": 1})
                            self.assertEqual(wait_run(run_id)["status"], "success")
                            self.assertEqual(upgraded.stream_state()["offset"], 13)
                    finally:
                        upgraded.shutdown()


@unittest.skipUnless(os.environ.get("MINIFLOW_TEST_POSTGRES_URL"),
                     "Requires an isolated PostgreSQL database named miniflow_test_*")
class PostgresUpgradeTests(unittest.TestCase):
    def test_postgres_migration_rollback_json_timestamps_and_stream_execution(self):
        from urllib.parse import urlsplit
        url = os.environ["MINIFLOW_TEST_POSTGRES_URL"]
        if not urlsplit(url).path.removeprefix("/").startswith("miniflow_test_"):
            self.fail("Use a disposable database named miniflow_test_*")
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            source = root / "source.db"
            csv_path = root / "fixture.csv"
            fixture(csv_path)
            with patch.dict(os.environ, {"DATABASE_URL": "sqlite:///" + source.as_posix()}):
                with closing(db.sqlite_connection(source)) as connection:
                    create_v1_schema(connection)
                    connection.execute("INSERT INTO stream_checkpoint(key,producer_offset,consumer_offset) "
                                       "VALUES ('main',2,2)")
                    connection.executemany(
                        "INSERT INTO raw_attacks(ts,src_ip,dst_ip,protocol,attack_type,severity,anomaly) "
                        "VALUES (?,?,?,?,?,?,?)", [
                            ("2026-01-01T00:15:00+01:00", "192.0.2.20", "192.0.2.2", "tcp", "DDoS", "High", 95),
                            ("2025-12-31T23:30:00Z", "192.0.2.21", "192.0.2.2", "tcp", "DDoS", "High", 95),
                        ])
                    connection.commit()
                with patch.object(generic_data, "UPLOAD_DIR", root):
                    dataset, _ = generic_data.create_uploaded_dataset(
                        "test.json", b'[{"score":3,"fields":{"x":1}}]', "json")
                    dataset_id = dataset["id"]
                    run_id = db.execute("INSERT INTO runs(pipeline,status) VALUES ('generic_ingest','success')")["lastrowid"]
                    generic_data.ingest_dataset({"run_id": run_id, "params": {"dataset_id": dataset_id},
                                                 "log": lambda *_: None})
                    db.execute("UPDATE datasets SET created_at=? WHERE id=?",
                               ("2026-01-01T01:02:03.456789+01:00", dataset_id))
            with patch.dict(os.environ, {"DATABASE_URL": url, "ASSETS_DATABASE_URL": "",
                                         "WAREHOUSE_DATABASE_URL": "", "DATASET_PATH": str(csv_path),
                                         "DATA_UPLOAD_DIR": str(root)}):
                migrate([source])
                migrate([source])
                self.assertEqual(generic_data.dataset_records(dataset_id)[0]["payload"]["fields"], {"x": 1})
                self.assertTrue(db.fetch_one("SELECT created_at FROM datasets WHERE id=?",
                                             (dataset_id,))["created_at"].startswith("2026-01-01 00:02:03"))
                self.assertEqual(db.fetch_all("SELECT src_ip FROM raw_attacks ORDER BY ts"),
                                 [{"src_ip": "192.0.2.20"}, {"src_ip": "192.0.2.21"}])
                self.assertEqual(db.fetch_one("SELECT consumer_offset FROM stream_progress "
                                              "WHERE key='stream:stream_cyber'")["consumer_offset"], 2)
                db.execute("INSERT INTO xcom(run_id,task,key,value) VALUES (1,'fixture','extra','1')")
                with closing(sqlite3.connect(source)) as connection:
                    connection.execute("UPDATE datasets SET name='changed'")
                    connection.commit()
                with self.assertRaisesRegex(RuntimeError, "Parity check failed"):
                    migrate([source])
                self.assertEqual(generic_data.get_dataset(dataset_id)["name"], "test.json")
                # Recreate the version-5 stream schema that predated the new columns.
                with db.transaction() as connection:
                    connection.execute("ALTER TABLE alerts DROP COLUMN source_status")
                    connection.execute("ALTER TABLE stream_events DROP COLUMN source_status")
                    connection.execute("ALTER TABLE stream_events DROP COLUMN risk_score")
                    connection.execute("DELETE FROM schema_migrations WHERE version>=6")
                engine = Engine(PIPELINES, start_scheduler=False)
                try:
                    engine.configure_pipeline("main", "stream_cyber", {})
                    run_id = engine.trigger("stream_cyber", params={"limit": 2, "batch_size": 2})
                    other = engine.trigger("main", params={"limit": 1})
                    self.assertEqual(wait_run(run_id)["status"], "success")
                    self.assertEqual(wait_run(other)["status"], "success")
                    self.assertEqual(engine.stream_state()["offset"], 4)
                    self.assertEqual(engine.stream_state("main")["offset"], 1)
                    self.assertEqual(engine.run_detail(run_id)["tasks"][0]["status"], "success")
                    self.assertIn("source_status", db.fetch_one("SELECT * FROM stream_events LIMIT 1"))
                    dashboard = engine.state("dashboard")["dashboard"]
                    self.assertGreater(dashboard["task_success"], 0)
                    self.assertEqual(dashboard["run_total"],
                                     sum(dashboard["run_statuses"].values()))
                    self.assertGreaterEqual(dashboard["run_success"], 2)
                    newest = engine.run_history(limit=1)
                    older = engine.run_history(limit=1,
                                               before_id=newest[0]["id"])
                    self.assertTrue(older)
                    self.assertLess(older[0]["id"], newest[0]["id"])
                    with csv_path.open("a", newline="", encoding="utf-8") as handle:
                        csv.writer(handle).writerow(["invalid", "192.0.2.5", "192.0.2.2", "tcp", "DDoS", "High", 60])
                    batch_id = engine.trigger("elt_cyber", params={"error_policy": "continue"})
                    self.assertEqual(wait_run(batch_id)["status"], "success")
                    self.assertEqual(db.fetch_one("SELECT COUNT(*) AS n FROM clean_attacks_elt")["n"], 5)
                    reject = db.fetch_one("SELECT row_number,payload FROM record_errors WHERE run_id=?", (batch_id,))
                    self.assertEqual(reject["row_number"], 4)
                    self.assertEqual(reject["payload"]["Timestamp"], "invalid")
                finally:
                    engine.shutdown()
