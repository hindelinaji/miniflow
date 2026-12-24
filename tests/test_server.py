import csv
import io
import json
import os
import sys
import threading
import tempfile
import time
import unittest
from http.server import ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace
from urllib.parse import quote
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import server as app


class ServerSmokeTests(unittest.TestCase):
    def setUp(self):
        self.previous_engine = app.ENGINE
        app.ENGINE = SimpleNamespace(state=lambda: {"totals": {}, "runs": []})
        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), app.Handler)
        self.httpd.daemon_threads = True
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.base_url = f"http://127.0.0.1:{self.httpd.server_port}"

    def tearDown(self):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)
        app.ENGINE = self.previous_engine

    def test_state_endpoint(self):
        with urlopen(self.base_url + "/api/state", timeout=2) as response:
            self.assertEqual(response.status, 200)
            self.assertEqual(json.load(response), {"totals": {}, "runs": []})

    def test_runtime_parameter_validation_rejects_without_creating_runs(self):
        from engine import Engine
        from pipelines import PIPELINES

        with tempfile.TemporaryDirectory() as folder, patch.dict(os.environ, {
                "DATABASE_URL": "sqlite:///" + (Path(folder) / "app.db").as_posix(),
        }), patch.object(app.generic_data, "get_dataset", return_value={"id": "sales"}):
            app.ENGINE = Engine(PIPELINES, start_scheduler=False)
            try:
                for route, payload, message in (
                    ("/api/trigger", {"pipeline": "etl_cyber", "params": {
                        "invented": 1, "rerun_of": 10}}, "Unknown parameters: invented, rerun_of"),
                    ("/api/batch/start", {"pipeline": "backfill_selective"},
                     "Missing parameter: days"),
                    ("/api/batch/start", {"pipeline": "backfill_selective", "params": []},
                     "JSON body must be an object"),
                    ("/api/trigger", {"pipeline": "etl_cyber", "params": {"error_policy": "other"}},
                     "error_policy must be one of"),
                    ("/api/streams/start", {"params": {"batch_sze": 2}},
                     "Unknown parameters: batch_sze"),
                    ("/api/datasets/sales/ingest", {"incremental_feld": "updated_at"},
                     "Unknown parameters: incremental_feld"),
                ):
                    with self.subTest(route=route, payload=payload):
                        request = Request(self.base_url + route, data=json.dumps(payload).encode(),
                                          headers={"Content-Type": "application/json"}, method="POST")
                        with self.assertRaises(HTTPError) as error:
                            urlopen(request, timeout=5)
                        with error.exception as response:
                            self.assertEqual(response.code, 400)
                            self.assertIn(message, json.load(response)["error"])
                self.assertEqual(app.ENGINE.run_history(), [])
            finally:
                app.ENGINE.shutdown()

    @unittest.skipUnless(os.environ.get("MINIFLOW_TEST_BROWSER"),
                         "Set MINIFLOW_TEST_BROWSER to test the Batch form with Chromium")
    def test_batch_form_runs_parameterized_workflows(self):
        from engine import Engine
        from pipelines import PIPELINES
        from playwright.sync_api import expect, sync_playwright

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.dict(os.environ, {
                    "DATABASE_URL": "sqlite:///" + (root / "app.db").as_posix(),
                    "WAREHOUSE_DATABASE_URL": "sqlite:///" + (root / "warehouse.db").as_posix(),
                    "PROJECT_DIR": folder,
                    "DATASET_PATH": str(ROOT / "data/raw/cybersecurity_attacks.csv"),
                    "DATA_UPLOAD_DIR": str(root / "uploads"),
            }), patch.object(app.generic_data, "UPLOAD_DIR", root / "uploads"):
                app.ENGINE = Engine(PIPELINES, start_scheduler=False)
                try:
                    dataset, _ = app.generic_data.create_uploaded_dataset(
                        "sales.csv", b"product,quantity\napples,4\n", "csv")
                    with sync_playwright() as playwright:
                        browser = playwright.chromium.launch(
                            executable_path=os.environ["MINIFLOW_TEST_BROWSER"])
                        page = browser.new_page()
                        errors = []
                        page.on("pageerror", lambda error: errors.append(str(error)))
                        page.goto(self.base_url)

                        def open_batch(pipeline):
                            page.locator('nav button[data-page="workflows"]').click()
                            page.locator('#workflows button[data-pipeline="' + pipeline + '"]').wait_for()
                            page.locator('button[data-page="batch"]').click()
                            page.locator("#batchPipelineSelect").select_option(pipeline)

                        open_batch("backfill_selective")
                        page.locator("#batchStart").click()
                        expect(page.locator("#batchStatus")).to_contain_text("Missing parameter: days")
                        page.locator("#batchParam_days").fill("2025-02-31")
                        page.locator("#batchStart").click()
                        expect(page.locator("#batchStatus")).to_contain_text("Enter valid dates")
                        self.assertEqual(app.ENGINE.run_history(), [])

                        for pipeline, fields, expected in (
                            ("backfill_selective", {"days": "2025-01-01", "attack_type": "Reconnaissance"},
                             {"days": ["2025-01-01"], "attack_type": "Reconnaissance"}),
                            ("backfill_range", {"start": "2025-01-01", "end": "2025-01-02"},
                             {"start": "2025-01-01", "end": "2025-01-02", "chunk_size": 3}),
                            ("reprocess_selective", {"days": "2025-01-01, 2025-01-02"},
                             {"days": ["2025-01-01", "2025-01-02"]}),
                            ("generic_ingest", {"dataset_id": dataset["id"]}, {"dataset_id": dataset["id"]}),
                            ("etl_cyber", {}, {"error_policy": "fail"}),
                            ("elt_cyber", {}, {"error_policy": "fail"}),
                        ):
                            with self.subTest(pipeline=pipeline):
                                open_batch(pipeline)
                                for name, value in fields.items():
                                    control = page.locator("#batchParam_" + name)
                                    if name == "dataset_id":
                                        control.select_option(value)
                                    else:
                                        if name == "attack_type":
                                            page.locator("#batchOptional summary").click()
                                        control.fill(value)
                                with page.expect_response(lambda response: response.request.method == "POST"
                                                          and response.url.endswith("/api/batch/start")) as reply:
                                    page.locator("#batchStart").click()
                                self.assertEqual(reply.value.status, 202, reply.value.text())
                                run_id = reply.value.json()["run_id"]
                                expect(page.locator("#runTitle")).to_contain_text(f"Run #{run_id} · {pipeline} · success",
                                                                                 timeout=45000)
                                self.assertGreater(page.locator("#graph .graph-node.success").count(), 0)
                                stored = json.loads(app.ENGINE.run_detail(run_id)["run"]["params"])
                                self.assertEqual({key: stored[key] for key in expected}, expected)

                        page.locator('nav button[data-page="workflows"]').click()
                        page.locator("#workflowSelect").select_option("generic_ingest")
                        page.locator("#scheduleEnabled").check()
                        expect(page.locator("#scheduleSave")).to_be_disabled()
                        expect(page.locator("#scheduleRequirements")).to_contain_text("dataset_id")
                        page.locator("#scheduleEnabled").uncheck()
                        expect(page.locator("#scheduleSave")).to_be_enabled()
                        self.assertEqual(errors, [])
                        browser.close()
                finally:
                    app.ENGINE.shutdown()

    @unittest.skipUnless(os.environ.get("MINIFLOW_TEST_BROWSER"),
                         "Set MINIFLOW_TEST_BROWSER to test Streaming with Chromium")
    def test_streaming_form_replays_an_uploaded_csv_dataset(self):
        from engine import Engine
        from pipelines import PIPELINES
        from playwright.sync_api import expect, sync_playwright

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            csv_data = (
                "Timestamp,Source IP Address,Destination IP Address,Protocol,Attack Type,"
                "Severity Level,Anomaly Scores\n"
                "2026-01-01T00:00:00Z,192.0.2.10,192.0.2.20,TCP,Intrusion,High,90\n"
            ).encode()
            with patch.dict(os.environ, {
                    "DATABASE_URL": "sqlite:///" + (root / "app.db").as_posix(),
                    "WAREHOUSE_DATABASE_URL": "sqlite:///" + (root / "warehouse.db").as_posix(),
                    "ASSETS_DATABASE_URL": "sqlite:///" + (root / "assets.db").as_posix(),
                    "PROJECT_DIR": folder,
                    "DATASET_PATH": "",
                    "DATA_UPLOAD_DIR": str(root / "uploads"),
            }), patch.object(app.generic_data, "UPLOAD_DIR", root / "uploads"):
                app.ENGINE = Engine(PIPELINES, start_scheduler=False)
                try:
                    app.generic_data.create_uploaded_dataset(
                        "creditcard.csv", b"Time,V1,Amount,Class\n0,1.2,12.5,1\n", "csv")
                    with sync_playwright() as playwright:
                        browser = playwright.chromium.launch(
                            executable_path=os.environ["MINIFLOW_TEST_BROWSER"])
                        page = browser.new_page()
                        page.goto(self.base_url)
                        page.locator('nav button[data-page="streaming"]').click()
                        source = page.locator("#streamDataset")
                        expect(source).to_contain_text(
                            "No compatible CSV datasets available")
                        expect(source).not_to_contain_text("Configured default CSV")
                        expect(page.locator("#streamStart")).to_be_disabled()
                        expect(page.locator("#streamReplay")).to_be_disabled()

                        dataset, _ = app.generic_data.create_uploaded_dataset(
                            "streaming.csv", csv_data, "csv")
                        page.reload()
                        page.locator('nav button[data-page="streaming"]').click()
                        expect(source).to_contain_text("streaming.csv")
                        expect(source).not_to_contain_text("creditcard.csv")
                        expect(source).not_to_contain_text("Configured default CSV")
                        source.select_option(dataset["id"])
                        page.locator("#streamLimit").fill("1")
                        expect(page.locator("#streamStart")).to_be_enabled()
                        with page.expect_response(
                                lambda response: response.request.method == "POST"
                                and response.url.endswith("/api/streams/start")) as reply:
                            page.locator("#streamStart").click()
                        self.assertEqual(reply.value.status, 202, reply.value.text())
                        run_id = reply.value.json()["run_id"]
                        deadline = time.time() + 15
                        detail = None
                        while time.time() < deadline:
                            detail = app.ENGINE.run_detail(run_id)
                            if detail["run"]["status"] in ("success", "failed", "stopped"):
                                break
                            time.sleep(0.05)
                        self.assertEqual(detail["run"]["status"], "success", detail["run"])
                        self.assertEqual(
                            json.loads(detail["run"]["params"])["dataset_id"], dataset["id"])
                        self.assertEqual(app.database.fetch_one(
                            "SELECT COUNT(*) AS n FROM stream_events WHERE run_id=?",
                            (run_id,))["n"], 1)
                        browser.close()
                finally:
                    app.ENGINE.shutdown()

    def test_task_logs_csv_export_is_structured_and_downloadable(self):
        rows = [{
            "timestamp": "2026-12-19 02:00:00",
            "run_id": 42,
            "task_name": "normalize, validate",
            "level": "INFO",
            "message": "Processed 3 rows\nStatus: complete",
        }]
        with patch.object(app.database, "fetch_all", return_value=rows) as fetch_all:
            with urlopen(self.base_url + "/api/export/logs", timeout=2) as response:
                body = response.read()
                self.assertEqual(response.headers["Content-Type"], "text/csv; charset=utf-8")
                self.assertEqual(
                    response.headers["Content-Disposition"],
                    'attachment; filename="miniflow-task-logs.csv"')
        fetch_all.assert_called_once()
        self.assertTrue(body.startswith(b"\xef\xbb\xbf"))
        records = csv.DictReader(io.StringIO(body.decode("utf-8-sig")))
        self.assertEqual(
            records.fieldnames, ["timestamp", "run_id", "task_name", "level", "message"])
        self.assertEqual(next(records), {**rows[0], "run_id": str(rows[0]["run_id"])})

    def test_stop_playbook_pauses_automatic_replacement_until_resumed(self):
        import db
        from engine import Engine

        class WaitingEngine(Engine):
            def _spawn(self, run_id, task, attempt, params, stop, xcom=None):
                return ("stopped" if stop.wait(20) else "success"), None, None

        def post(path, body):
            request = Request(self.base_url + path, data=json.dumps(body).encode(),
                              headers={"Content-Type": "application/json"})
            with urlopen(request, timeout=10) as response:
                return json.load(response)

        def add_alert(second, attack_type):
            return app.ENGINE.create_alert({
                "ts": f"2026-01-01 00:00:0{second}", "src_ip": "192.0.2.1", "dst_ip": "192.0.2.2",
                "attack_type": attack_type, "severity": "High", "anomaly": 96,
            })

        def check_stopped(run_id):
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if db.fetch_one("SELECT status FROM runs WHERE id=?", (run_id,))["status"] == "stopped":
                    return
                time.sleep(.05)
            self.fail(f"Run {run_id} did not stop")

        with tempfile.TemporaryDirectory() as folder:
            url = "sqlite:///" + (Path(folder) / "automation.db").as_posix()
            with patch.dict(os.environ, {"DATABASE_URL": url}):
                name = "respond_ddos"
                app.ENGINE = WaitingEngine(app.PIPELINES, start_scheduler=False)
                try:
                    current = add_alert(1, "DDoS")
                    queued = add_alert(2, "DDoS")
                    malware = add_alert(3, "Malware")
                    run_id = app.ENGINE.dispatch_alert(current)
                    self.assertIsNotNone(run_id)
                    self.assertEqual(post("/api/playbooks/stop", {"name": name}),
                                     {"run_id": run_id, "paused": True})
                    check_stopped(run_id)
                    self.assertEqual(app.ENGINE.pending_auto_alerts(), [{"id": malware}])
                    self.assertIsNone(app.ENGINE.dispatch_alert(queued))
                    self.assertEqual(db.fetch_one("SELECT status FROM alerts WHERE id=?", (queued,))["status"], "new")
                finally:
                    app.ENGINE.shutdown()

                app.ENGINE = WaitingEngine(app.PIPELINES, start_scheduler=False)
                try:
                    state = next(p for p in app.ENGINE.pipeline_states() if p["name"] == name)
                    self.assertTrue(state["auto_dispatch_paused"])
                    manual = post("/api/playbooks/run", {"name": name, "alert_id": current})["run_id"]
                    self.assertTrue(post("/api/stop", {"run_id": manual})["ok"])
                    check_stopped(manual)
                    self.assertEqual(post("/api/playbooks/automation", {"name": name, "paused": False}),
                                     {"paused": False})
                    self.assertIsNotNone(app.ENGINE.dispatch_alert(queued))
                finally:
                    app.ENGINE.shutdown()

    def test_live_feed_playbook_graph_and_selected_csv(self):
        import db
        from engine import Engine
        from sample_demos import sample_path

        def request(path, params=None):
            data = None if params is None else json.dumps(params).encode()
            with urlopen(Request(self.base_url + path, data=data,
                                 headers={"Content-Type": "application/json"}), timeout=8) as response:
                return json.load(response)

        def wait_for(check):
            deadline = time.monotonic() + 120
            while time.monotonic() < deadline:
                result = check()
                if result:
                    return result
                time.sleep(.1)
            self.fail("Run did not reach the expected state")

        def terminal(run_id):
            detail = request(f"/api/run/{run_id}")
            return detail if detail["run"]["status"] in ("success", "failed", "stopped") else None

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            csv_path = sample_path("cybersecurity_attacks")
            urls = {key: "sqlite:///" + (root / name).as_posix() for key, name in (
                ("DATABASE_URL", "app.db"), ("WAREHOUSE_DATABASE_URL", "warehouse.db"),
                ("ASSETS_DATABASE_URL", "assets.db"))}
            with patch.dict(os.environ, {**urls, "PROJECT_DIR": directory,
                                        "DATASET_PATH": str(csv_path), "DATA_UPLOAD_DIR": directory}), \
                    patch.object(app, "CSV", csv_path), patch.object(app.generic_data, "UPLOAD_DIR", root):
                app.ENGINE = Engine(app.PIPELINES, start_scheduler=False)
                try:
                    feed = request("/api/feed/start", {"interval": .1})["run_id"]
                    wait_for(lambda: request("/api/feed/state")["offset"] >= 2)
                    self.assertEqual(request("/api/feed/state")["state"], "running")
                    self.assertTrue(request("/api/feed/stop", {})["ok"])
                    self.assertEqual(wait_for(lambda: terminal(feed))["run"]["status"], "stopped")

                    alert = request("/api/alerts/simulate", {})["alert_id"]
                    self.assertNotIn({"id": alert}, app.ENGINE.pending_auto_alerts())
                    run = request("/api/playbooks/run", {"name": "respond_intrusion", "alert_id": alert,
                                                         "threshold": 0})["run_id"]
                    detail = wait_for(lambda: terminal(run))
                    self.assertEqual(detail["run"]["status"], "success", detail["run"])
                    self.assertEqual(len(detail["tasks"]), 6)
                    self.assertTrue(all(task["status"] == "success" for task in detail["tasks"]))
                    self.assertEqual(detail["tasks"][-1]["depends_on"], ["notify"])

                    # The ETL must pick the selected upload instead of the configured demo file.
                    selected_rows = b"Timestamp,Source IP Address,Destination IP Address,Protocol,Attack Type,Severity Level,Anomaly Scores\n2026-01-01 00:00:00,192.0.2.51,192.0.2.52,TCP,Intrusion,High,90\n"
                    upload = Request(self.base_url + "/api/datasets/upload?filename=selected.csv",
                                     data=selected_rows, headers={"Content-Type": "text/csv"})
                    with urlopen(upload, timeout=8) as response:
                        dataset = json.load(response)["dataset"]["id"]
                    etl = request("/api/trigger", {"pipeline": "etl_cyber", "params": {"dataset_id": dataset}})
                    detail = wait_for(lambda: terminal(etl["run_id"]))
                    self.assertEqual(detail["run"]["status"], "success", detail["run"])
                    self.assertEqual(db.fetch_all("SELECT src_ip FROM clean_attacks", database="warehouse"),
                                     [{"src_ip": "192.0.2.51"}])
                finally:
                    app.ENGINE.shutdown()

    def test_run_history_endpoint_supports_keyset_pagination(self):
        from unittest.mock import Mock

        engine = SimpleNamespace(run_history=Mock(return_value=[{"id": 12}]))
        app.ENGINE = engine
        with urlopen(self.base_url + "/api/runs?limit=7&before_id=42",
                     timeout=2) as response:
            self.assertEqual(json.load(response), {"runs": [{"id": 12}]})
        engine.run_history.assert_called_once_with(limit=7, before_id=42)

        engine.run_history.side_effect = ValueError(
            "Run history limit must be between 1 and 100")
        with self.assertRaises(HTTPError) as error:
            urlopen(self.base_url + "/api/runs?limit=101", timeout=2)
        self.assertEqual(error.exception.code, 400)
        with error.exception:
            self.assertIn("between 1 and 100",
                          json.load(error.exception)["error"])

    def test_kafka_events_endpoint_returns_persisted_payload_and_bounds_limit(self):
        rows = [{
            "id": 9, "topic": "sample.events", "partition_id": 1,
            "source_offset": 8, "event_id": "evt-8",
            "event_timestamp": "2026-01-01T00:00:00Z",
            "event_payload": '{"event_id":"evt-8"}', "processed_at": "2026-01-01",
        }]
        with patch.object(app.database, "fetch_all", return_value=rows) as fetch:
            with urlopen(self.base_url + "/api/kafka/events?limit=1", timeout=2) as response:
                body = json.load(response)
            self.assertEqual(body["events"][0]["event"], {"event_id": "evt-8"})
            fetch.assert_called_once()

        with self.assertRaises(HTTPError) as error:
            urlopen(self.base_url + "/api/kafka/events?limit=201", timeout=2)
        self.assertEqual(error.exception.code, 400)
        with error.exception:
            self.assertIn("between 1 and 200", json.load(error.exception)["error"])

    def test_streaming_dataset_endpoint_lists_only_compatible_csv_sources(self):
        datasets = [
            {"id": "valid", "name": "alerts.csv", "format": "csv",
             "source_kind": "upload", "status": "ready", "row_count": 1,
             "headers": ["source_ip", "destination_ip", "event_type", "severity",
                         "risk_score"], "source_uri": "private/path"},
            {"id": "creditcard", "name": "creditcard.csv", "format": "csv",
             "source_kind": "upload", "status": "ready", "row_count": 10,
             "headers": ["Time", "V1", "Amount", "Class"], "source_uri": "private/path"},
            {"id": "json", "name": "alerts.json", "format": "json",
             "source_kind": "upload", "status": "ready", "row_count": 1,
             "headers": ["source_ip", "destination_ip", "event_type", "severity",
                         "risk_score"]},
            {"id": "workflow", "name": "output.csv", "format": "csv",
             "source_kind": "workflow", "status": "ready", "row_count": 1,
             "headers": ["source_ip", "destination_ip", "event_type", "severity",
                         "risk_score"]},
        ]
        with patch.object(app.generic_data, "list_datasets", return_value=datasets):
            with urlopen(self.base_url + "/api/streaming/datasets", timeout=2) as response:
                body = json.load(response)
        self.assertEqual([dataset["id"] for dataset in body["datasets"]], ["valid"])
        self.assertNotIn("source_uri", body["datasets"][0])
        with patch.object(app.generic_data, "list_datasets", return_value=[datasets[1]]):
            with urlopen(self.base_url + "/api/streaming/datasets", timeout=2) as response:
                body = json.load(response)
        self.assertEqual(body["datasets"], [])

    def test_kafka_dashboard_summary_includes_live_consumer_diagnostics(self):
        class Connection:
            @staticmethod
            def execute(query, _params):
                if "FROM kafka_events" in query:
                    return SimpleNamespace(fetchone=lambda: {
                        "count": 3, "latest": "2026-01-02T00:00:00Z"})
                return SimpleNamespace(fetchone=lambda: {
                    "count": 1, "latest": "2026-01-02T00:01:00Z"})

            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

        consumer_status = {
            "status": "configured", "topic": "sample.events", "running": True,
            "connection_state": "reconnecting", "received": 4, "processed": 3,
            "failed": 1, "duplicates": 2, "last_error": "Broker unavailable",
        }
        with patch.object(app.database, "connection", return_value=Connection()):
            summary = app.kafka_summary(consumer_status)
        self.assertEqual(summary["connection_state"], "reconnecting")
        self.assertEqual(summary["accepted"], 3)
        self.assertEqual(summary["rejected"], 1)
        self.assertEqual(summary["received"], 4)
        self.assertEqual(summary["processed"], 3)
        self.assertEqual(summary["failed"], 1)
        self.assertEqual(summary["duplicates"], 2)
        self.assertEqual(summary["last_error"], "Broker unavailable")
        self.assertEqual(summary["latest_activity"], "2026-01-02T00:01:00Z")

    def test_sample_kafka_publish_api_returns_published_count(self):
        with patch.object(app.kafka_connector, "validate_configuration", return_value={
                "brokers": "127.0.0.1:19092", "topic": "sample.events"}), \
                patch.object(app.sample_demos, "sample_path", return_value=Path("events.jsonl")), \
                patch("tools.publish_sample_events.publish", return_value=10) as publish:
            request = Request(
                self.base_url + "/api/sample-data/run",
                data=json.dumps({"mode": "kafka_publish", "limit": 10}).encode(),
                headers={"Content-Type": "application/json"}, method="POST")
            with urlopen(request, timeout=2) as response:
                body = json.load(response)
        self.assertEqual(body, {
            "published": 10, "topic": "sample.events", "brokers": "127.0.0.1:19092"})
        publish.assert_called_once_with(Path("events.jsonl"), "127.0.0.1:19092",
                                        "sample.events", 10)

    def test_dashboard_views_omit_technical_details(self):
        def request(path):
            with urlopen(self.base_url + path, timeout=8) as response:
                return json.load(response)

        detail = {
            "run": {"id": 7, "status": "failed", "params": '{"source":"internal"}', "start_offset": 42,
                    "error": "Timeout: exceeded 30 seconds"},
            "tasks": [{"id": 19, "task": "load", "task_type": "internal_handler", "result": "raw output",
                       "status": "failed", "metrics": {"processed": 4, "output_dataset_id": "private-id"}}],
            "attempts": [], "graph_warning": None,
            "logs": [
                {"run_id": 7, "task": "load", "ts": "2026-01-01", "level": "ERROR",
                 "msg": "Traceback (most recent call last):\nFile /private/work.py"},
                {"run_id": 7, "task": "load", "ts": "2026-01-01", "level": "INFO", "msg": "Attempt 1/1"},
            ],
        }
        app.ENGINE.run_detail = lambda _run_id: detail
        app.ENGINE.stream_state = lambda _pipeline: {
            "state": "running", "health": "healthy", "run_id": 7, "limit": 0, "migration_blocked": False,
            "processed_count": 4, "failed_count": 1, "throughput": 1.5, "updated_at": "2026-01-01",
            "offset": 5, "generation": 2, "error": None,
        }
        visible = request("/api/run/7?view=dashboard")
        self.assertNotIn("params", visible["run"])
        self.assertNotIn("start_offset", visible["run"])
        self.assertIn("30 second", visible["run"]["error"])
        self.assertTrue({"id", "task_type", "result"}.isdisjoint(visible["tasks"][0]))
        self.assertEqual(visible["tasks"][0]["metrics"], {"processed": 4})
        self.assertEqual([row["msg"] for row in visible["logs"]], ["Attempt 1/1"])
        self.assertEqual(request("/api/run/7")["tasks"][0]["result"], "raw output")
        stream = request("/api/streams?view=dashboard")
        self.assertTrue(stream["has_checkpoint"])
        self.assertTrue({"offset", "generation"}.isdisjoint(stream))
        self.assertEqual(set(request("/api/config?view=data_import")),
                         {"data_upload_max_bytes", "database_sources"})

        with tempfile.TemporaryDirectory() as folder, patch.object(app, "KAFKA_CONSUMER", None):
            target = "sqlite:///" + (Path(folder) / "dashboard.db").as_posix()
            with patch.dict(os.environ, {"DATABASE_URL": target, "MINIFLOW_KAFKA_BROKERS": "internal:9092",
                                         "MINIFLOW_KAFKA_TOPIC": "ui-check"}):
                app.database.initialize_schema()
                app.database.execute("INSERT INTO kafka_events(topic,partition_id,source_offset,original_event,"
                                     "event_payload,processed_at) VALUES (?,?,?,?,?,?)",
                                     ("ui-check", 0, 1, '{"secret":1}', '{"secret":1}', "2026-01-01 01:00:00"))
                kafka_status = request("/api/kafka?view=dashboard")
                self.assertEqual((kafka_status["accepted"], kafka_status["rejected"]), (1, 0))
                self.assertEqual(kafka_status["latest_activity"], "2026-01-01 01:00:00")
                self.assertTrue({"brokers", "group", "topic", "last_error"}.isdisjoint(kafka_status))

    def test_unexpected_api_errors_return_safe_json(self):
        def broken_state():
            raise RuntimeError("private database detail")

        app.ENGINE = SimpleNamespace(state=broken_state)
        with self.assertRaises(HTTPError) as error:
            urlopen(self.base_url + "/api/state", timeout=2)
        self.assertEqual(error.exception.code, 500)
        with error.exception:
            body = json.load(error.exception)
        self.assertEqual(body, {"error": "Internal server error"})

    def test_simulate_attack_reports_missing_dataset(self):
        request = Request(self.base_url + "/api/alerts/simulate",
                          data=b"{}", headers={"Content-Type": "application/json"},
                          method="POST")
        with patch.object(app, "CSV", ROOT / "missing-test-dataset.csv"):
            with self.assertRaises(HTTPError) as error:
                urlopen(request, timeout=2)
        self.assertEqual(error.exception.code, 503)
        with error.exception:
            self.assertIn("Set DATASET_PATH or PROJECT_DIR",
                          json.load(error.exception)["error"])

    def test_dataset_ingestion_duplicate_returns_conflict_and_active_run_id(self):
        from unittest.mock import Mock

        engine = SimpleNamespace(
            active_run=Mock(return_value={"id": 293}),
            trigger=Mock())
        app.ENGINE = engine
        request = Request(
            self.base_url + "/api/datasets/test-dataset/ingest",
            data=b"{}", headers={"Content-Type": "application/json"},
            method="POST")
        with patch.object(app.generic_data, "get_dataset",
                          return_value={"id": "test-dataset"}):
            with self.assertRaises(HTTPError) as error:
                urlopen(request, timeout=2)
        self.assertEqual(error.exception.code, 409)
        with error.exception:
            response = json.load(error.exception)
        self.assertIn("run #293 is still running", response["error"])
        engine.trigger.assert_not_called()

    def test_dataset_ingestion_concurrent_trigger_returns_conflict(self):
        from unittest.mock import Mock
        from engine import MaxActiveRunsError

        engine = SimpleNamespace(
            active_run=Mock(side_effect=[None, {"id": 294}]),
            trigger=Mock(side_effect=MaxActiveRunsError("generic_ingest")))
        app.ENGINE = engine
        request = Request(
            self.base_url + "/api/datasets/test-dataset/ingest",
            data=b"{}", headers={"Content-Type": "application/json"},
            method="POST")
        with patch.object(app.generic_data, "get_dataset",
                          return_value={"id": "test-dataset"}):
            with self.assertRaises(HTTPError) as error:
                urlopen(request, timeout=2)
        self.assertEqual(error.exception.code, 409)
        with error.exception:
            self.assertIn("run #294 is still running",
                          json.load(error.exception)["error"])

    def test_dataset_upload_accepts_multipart_csv(self):
        boundary = "miniflow-test-boundary"
        body = (
            f"--{boundary}\r\n"
            'Content-Disposition: form-data; name="file"; filename="sales.csv"\r\n'
            "Content-Type: text/csv\r\n\r\n"
            "customer,amount\r\nc-1,12\r\n"
            f"\r\n--{boundary}--\r\n"
        ).encode()
        dataset = {
            "id": "test-id", "name": "sales.csv", "format": "csv",
            "source_kind": "upload", "headers": ["customer", "amount"],
            "mapping": {}, "status": "ready", "row_count": 0,
            "created_at": "2026-01-01 00:00:00",
        }
        request = Request(
            self.base_url + "/api/datasets/upload", data=body,
            headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
            method="POST")
        with patch.object(app.generic_data, "create_uploaded_dataset",
                          return_value=(dataset, [{"customer": "c-1", "amount": "12"}])):
            with urlopen(request, timeout=2) as response:
                self.assertEqual(response.status, 201)
                result = json.load(response)
        self.assertEqual(result["dataset"]["id"], "test-id")
        self.assertEqual(result["preview"][0]["customer"], "c-1")

    def test_dataset_upload_rejects_cross_origin_browser_request(self):
        request = Request(
            self.base_url + "/api/datasets/upload", data=b"",
            headers={"Content-Type": "multipart/form-data; boundary=x",
                     "Origin": "http://attacker.example"},
            method="POST")
        with self.assertRaises(HTTPError) as error:
            urlopen(request, timeout=2)
        self.assertEqual(error.exception.code, 403)
        error.exception.close()

    def test_dataset_api_runs_generic_pipeline_end_to_end(self):
        import db as database
        from engine import Engine
        from pipelines import PIPELINES

        with tempfile.TemporaryDirectory() as folder:
            db_path = Path(folder) / "api-test.db"
            upload_dir = Path(folder) / "uploads"
            with patch.dict(os.environ, {
                    "DATABASE_URL": "sqlite:///" + str(db_path).replace("\\", "/"),
                    "DATA_UPLOAD_DIR": str(upload_dir),
            }), patch.object(app.generic_data, "UPLOAD_DIR", upload_dir):
                database.initialize_schema()
                app.ENGINE = Engine(
                    {"generic_ingest": PIPELINES["generic_ingest"]},
                    start_scheduler=False)
                body = b"source,kind,score\nclient-1,purchase,42\n"
                upload = Request(
                    self.base_url + "/api/datasets/upload?filename=events.csv",
                    data=body, headers={"Content-Type": "text/csv"},
                    method="POST")
                with urlopen(upload, timeout=3) as response:
                    dataset_id = json.load(response)["dataset"]["id"]
                mapping = {
                    "timestamp": None, "source": "source",
                    "category": "kind", "score": "score"}
                mapping_request = Request(
                    self.base_url + f"/api/datasets/{dataset_id}/mapping",
                    data=json.dumps({"mapping": mapping}).encode(),
                    headers={"Content-Type": "application/json"}, method="POST")
                with urlopen(mapping_request, timeout=3) as response:
                    self.assertEqual(response.status, 200)
                rule_request = Request(
                    self.base_url + f"/api/datasets/{dataset_id}/rules",
                    data=json.dumps({"field": "score", "operator": "gte",
                                     "value": "40", "action": "ticket"}).encode(),
                    headers={"Content-Type": "application/json"}, method="POST")
                with urlopen(rule_request, timeout=3) as response:
                    self.assertEqual(response.status, 201)
                trigger = Request(
                    self.base_url + f"/api/datasets/{dataset_id}/ingest",
                    data=b"{}", headers={"Content-Type": "application/json"},
                    method="POST")
                with urlopen(trigger, timeout=3) as response:
                    run_id = json.load(response)["run_id"]
                deadline = time.monotonic() + 60
                run = None
                while time.monotonic() < deadline:
                    run = app.ENGINE.run_detail(run_id)
                    if run and run["run"]["status"] in (
                            "success", "failed", "stopped"):
                        break
                    time.sleep(0.05)
                self.assertIsNotNone(run)
                self.assertEqual(run["run"]["status"], "success", run)
                self.assertEqual(database.fetch_one(
                    "SELECT COUNT(*) AS n FROM dataset_events WHERE dataset_id=?",
                    (dataset_id,))["n"], 1)
                self.assertEqual(database.fetch_one(
                    "SELECT COUNT(*) AS n FROM dataset_tickets WHERE dataset_id=?",
                    (dataset_id,))["n"], 1)
                with urlopen(self.base_url + "/api/datasets/summary",
                             timeout=3) as response:
                    summary = json.load(response)
                self.assertEqual(
                    summary["latest_dataset"]["id"], dataset_id)
                self.assertEqual(
                    summary["latest_dataset"]["row_count"], 1)
                self.assertEqual(summary["latest_run"]["id"], run_id)
                self.assertEqual(summary["latest_run"]["status"], "success")
                task_dashboard = app.ENGINE.state()["dashboard"]
                self.assertEqual(task_dashboard["task_total"], 3)
                self.assertEqual(task_dashboard["task_success"], 3)
                self.assertEqual(task_dashboard["task_failed"], 0)
                self.assertEqual(
                    task_dashboard["task_statuses"], {"success": 3})
                self.assertEqual(
                    task_dashboard["latest_task_executions"][0]["task"],
                    "ingest_dataset")
                self.assertTrue(
                    task_dashboard["latest_task_executions"][0]["task_type"])
                self.assertEqual(
                    task_dashboard["run_total"],
                    sum(task_dashboard["run_statuses"].values()))
                self.assertGreaterEqual(task_dashboard["run_success"], 1)
                self.assertEqual(task_dashboard["run_success_rate"], 100)
                task_detail = run["tasks"][0]
                self.assertTrue(task_detail["task_type"])
                with urlopen(self.base_url +
                             f"/api/runs?before_id={run_id + 1}&limit=1",
                             timeout=3) as response:
                    self.assertEqual(json.load(response)["runs"][0]["id"],
                                     run_id)

    def test_sample_catalog_import_and_engine_demo_api(self):
        import db as database
        from engine import Engine
        from pipelines import PIPELINES

        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            with patch.dict(os.environ, {
                    "DATABASE_URL": "sqlite:///" + (root / "app.db").as_posix(),
                    "WAREHOUSE_DATABASE_URL": "sqlite:///" + (root / "warehouse.db").as_posix(),
                    "ASSETS_DATABASE_URL": "sqlite:///" + (root / "assets.db").as_posix(),
                    "PROJECT_DIR": str(root), "DATASET_PATH": "",
                    "DATA_UPLOAD_DIR": str(root / "uploads"),
            }):
                app.ENGINE = Engine(PIPELINES, start_scheduler=False)
                try:
                    catalog = json.load(urlopen(self.base_url + "/api/sample-data", timeout=5))
                    sample = next(item for item in catalog["samples"]
                                  if item["sample_id"] == "customers")
                    self.assertEqual(sample["row_count"], 20)
                    self.assertIn("email", sample["columns"])

                    request = Request(
                        self.base_url + "/api/sample-data/import",
                        data=json.dumps({"sample_id": "customers"}).encode(),
                        headers={"Content-Type": "application/json"}, method="POST")
                    with urlopen(request, timeout=5) as response:
                        imported = json.load(response)
                    dataset_id = imported["dataset"]["id"]
                    self.assertEqual(imported["dataset"]["source_kind"], "sample")
                    self.assertEqual(len(imported["preview"]), 20)
                    jsonl_request = Request(
                        self.base_url + "/api/sample-data/import",
                        data=json.dumps({"sample_id": "streaming_events"}).encode(),
                        headers={"Content-Type": "application/json"}, method="POST")
                    with self.assertRaises(HTTPError) as error:
                        urlopen(jsonl_request, timeout=5)
                    self.assertEqual(error.exception.code, 400)
                    error.exception.close()

                    launch = Request(
                        self.base_url + "/api/sample-data/run",
                        data=json.dumps({"mode": "customers_orders_etl"}).encode(),
                        headers={"Content-Type": "application/json"}, method="POST")
                    with urlopen(launch, timeout=5) as response:
                        started = json.load(response)
                    deadline = time.time() + 30
                    run = None
                    while time.time() < deadline:
                        run = app.ENGINE.run_detail(started["run_id"])
                        if run and run["run"]["status"] in ("success", "failed", "stopped"):
                            break
                        time.sleep(0.05)
                    self.assertEqual(run["run"]["status"], "success", run)
                    datasets = json.load(urlopen(self.base_url + "/api/datasets", timeout=5))
                    self.assertIn(dataset_id, [item["id"] for item in datasets["datasets"]])
                    output = next(item for item in datasets["datasets"]
                                  if item["source_kind"] == "workflow")
                    self.assertEqual(output["row_count"], 50)
                    preview = json.load(urlopen(
                        self.base_url + "/api/datasets/" +
                        quote(output["id"], safe=""), timeout=5))
                    self.assertEqual(len(preview["preview"]), 20)
                    self.assertIn("customer_email", preview["preview"][0])
                    self.assertEqual(database.fetch_one(
                        "SELECT COUNT(*) AS n FROM lineage WHERE run_id=?",
                        (started["run_id"],))["n"], 3)

                    for expected_processed in (20, 0):
                        incremental_request = Request(
                            self.base_url + "/api/sample-data/run",
                            data=json.dumps({
                                "mode": "incremental",
                                "sample_id": "incremental_events",
                                "incremental_field": "updated_at",
                            }).encode(),
                            headers={"Content-Type": "application/json"},
                            method="POST")
                        with urlopen(incremental_request, timeout=5) as response:
                            incremental_run_id = json.load(response)["run_id"]
                        deadline = time.time() + 30
                        incremental_run = None
                        while time.time() < deadline:
                            incremental_run = app.ENGINE.run_detail(incremental_run_id)
                            if incremental_run and incremental_run["run"]["status"] in (
                                    "success", "failed", "stopped"):
                                break
                            time.sleep(0.05)
                        self.assertEqual(
                            incremental_run["run"]["status"], "success", incremental_run)
                        self.assertEqual(
                            incremental_run["tasks"][0]["metrics"]["processed"],
                            expected_processed)
                finally:
                    app.ENGINE.shutdown()


if __name__ == "__main__":
    unittest.main()
