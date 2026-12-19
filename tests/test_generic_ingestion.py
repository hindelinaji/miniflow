import io
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import db as database
import generic_data


class GenericIngestionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        db_path = Path(self.temp.name) / "generic-test.db"
        self.env = patch.dict(os.environ, {
            "DATABASE_URL": "sqlite:///" + str(db_path).replace("\\", "/")
        })
        self.env.start()
        database.initialize_schema()
        self.upload_dir = Path(self.temp.name) / "uploads"
        self.upload_patch = patch.object(generic_data, "UPLOAD_DIR",
                                         self.upload_dir)
        self.upload_patch.start()

    def tearDown(self):
        self.upload_patch.stop()
        self.env.stop()
        self.temp.cleanup()

    def _ingest(self, dataset_id, batch_size=500, **params):
        parameters = {"dataset_id": dataset_id, **params}
        return generic_data.ingest_dataset(
            {"params": parameters, "run_id": 41,
             "log": lambda _message, _level: None},
            batch_size=batch_size)

    def test_arbitrary_csv_mapping_and_rule_actions_are_idempotent(self):
        csv_data = (
            "created_at,customer,event_type,amount\n"
            "2026-01-01T10:00:00Z,c-17,purchase,12.5\n"
            "2026-01-01T10:01:00Z,c-21,refund,3.0\n"
        ).encode()
        dataset, preview = generic_data.create_uploaded_dataset(
            "sales.csv", csv_data, "csv")
        self.assertEqual(dataset["headers"],
                         ["created_at", "customer", "event_type", "amount"])
        self.assertEqual(len(preview), 2)
        generic_data.save_mapping(dataset["id"], {
            "timestamp": "created_at", "source": "customer",
            "category": "event_type", "score": "amount"})
        generic_data.add_rule(dataset["id"], "score", "gte", 10, "ticket")
        generic_data.add_rule(dataset["id"], "category", "eq", "refund", "audit")

        first = self._ingest(dataset["id"], batch_size=1)
        second = self._ingest(dataset["id"], batch_size=1)
        self.assertEqual(first["processed"], 2)
        self.assertEqual(second["stored"], 2)
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) AS n FROM dataset_events WHERE dataset_id=?",
            (dataset["id"],))["n"], 2)
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) AS n FROM dataset_tickets WHERE dataset_id=?",
            (dataset["id"],))["n"], 1)
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) AS n FROM dataset_rule_results WHERE dataset_id=?",
            (dataset["id"],))["n"], 2)
        record = generic_data.dataset_records(dataset["id"], 2)[1]
        self.assertEqual(record["payload"]["customer"], "c-17")
        self.assertEqual(record["source_value"], "c-17")

    def test_json_nested_payload_is_preserved_without_mapping(self):
        content = json.dumps([
            {"device": "sensor-1", "reading": {"temperature": 22.4}},
            {"device": "sensor-2", "reading": {"temperature": 19.8}},
        ]).encode()
        dataset, _preview = generic_data.create_uploaded_dataset(
            "sensors.json", content, "json")
        self._ingest(dataset["id"])
        stored = generic_data.dataset_records(dataset["id"], 2)
        self.assertEqual(stored[0]["payload"]["reading"]["temperature"], 19.8)
        self.assertIsNone(stored[0]["score"])

    def test_json_headers_include_columns_after_preview_limit(self):
        records = [{"id": index} for index in range(20)]
        records.append({"id": 20, "late_column": "present"})
        dataset, preview = generic_data.create_uploaded_dataset(
            "late-column.json", json.dumps(records).encode(), "json")
        self.assertIn("late_column", dataset["headers"])
        self.assertEqual(len(preview), 20)

    def test_json_array_records_are_decoded_in_chunks(self):
        class TrackingStream(io.BytesIO):
            def __init__(self, content):
                super().__init__(content)
                self.largest_read = 0

            def read(self, size=-1):
                self.largest_read = max(self.largest_read, size)
                return super().read(size)

        content = json.dumps([
            {"id": index, "value": "x" * 24} for index in range(5000)
        ]).encode()
        stream = TrackingStream(content)
        records = list(generic_data.connectors.iter_json_records(stream))
        self.assertEqual(len(records), 5000)
        self.assertEqual(records[-1]["id"], 4999)
        self.assertLessEqual(stream.largest_read, 64 * 1024)

    def test_streamed_upload_accepts_more_than_10_mib_in_bounded_reads(self):
        class TrackingStream(io.BytesIO):
            def __init__(self, content):
                super().__init__(content)
                self.largest_read = 0

            def read(self, size=-1):
                self.largest_read = max(self.largest_read, size)
                return super().read(size)

        target_size = 10 * 1024 * 1024 + 128
        content = b"id,value\n" + b"1,x\n" * (target_size // 4)
        stream = TrackingStream(content)
        dataset, preview = generic_data.create_uploaded_dataset_from_stream(
            "large.csv", stream, len(content), "csv")
        stored_path = Path(dataset["source_uri"])
        self.assertGreater(stored_path.stat().st_size, 10 * 1024 * 1024)
        self.assertLessEqual(stream.largest_read, 1024 * 1024)
        self.assertEqual(preview[0], {"id": "1", "value": "x"})

    def test_streamed_upload_cleans_up_incomplete_file(self):
        with self.assertRaisesRegex(ValueError, "Incomplete upload body"):
            generic_data.create_uploaded_dataset_from_stream(
                "partial.csv", io.BytesIO(b"id\n1\n"), 100, "csv")
        self.assertEqual(list(self.upload_dir.iterdir()), [])

    def test_streamed_upload_honors_optional_configured_cap(self):
        with self.assertRaisesRegex(ValueError, "configured 3-byte limit"):
            generic_data.create_uploaded_dataset_from_stream(
                "limited.csv", io.BytesIO(b"id\n1\n"), 5, "csv", max_bytes=3)
        self.assertFalse(self.upload_dir.exists())

    def test_mapping_and_score_validation_fail_explicitly(self):
        dataset, _preview = generic_data.create_uploaded_dataset(
            "bad-score.csv", b"score\nnot-a-number\n", "csv")
        with self.assertRaisesRegex(ValueError, "Unknown column"):
            generic_data.save_mapping(dataset["id"], {
                "timestamp": None, "source": None,
                "category": None, "score": "missing"})
        generic_data.save_mapping(dataset["id"], {
            "timestamp": None, "source": None,
            "category": None, "score": "score"})
        with self.assertRaisesRegex(ValueError, "score must be numeric"):
            self._ingest(dataset["id"])
        self.assertEqual(generic_data.get_dataset(dataset["id"])["status"],
                         "failed")

    def test_domain_rules_quarantine_rejections_and_calculate_quality_score(self):
        content = (
            "customer_id,email,registration_date,quantity,unit_price,total_amount,severity\n"
            "C001,customer@example.invalid,2025-01-01,2,4.50,9.00,High\n"
            "C002,bad-email,not-a-date,-1,-3,-8,Unknown\n"
        ).encode()
        dataset, _preview = generic_data.create_uploaded_dataset(
            "domain-quality.csv", content, "csv")
        result = self._ingest(dataset["id"], batch_size=1, error_policy="continue",
                              quality={
                                  "required": ["customer_id", "email", "registration_date",
                                               "quantity", "unit_price", "total_amount",
                                               "severity"],
                                  "fields": ["customer_id", "email", "registration_date",
                                             "quantity", "unit_price", "total_amount",
                                             "severity"],
                                  "types": {"quantity": "integer", "unit_price": "number",
                                            "total_amount": "number"},
                                  "formats": {"email": "email", "registration_date": "date",
                                              "severity": "severity"},
                                  "constraints": {"quantity": {"gt": 0},
                                                  "unit_price": {"gte": 0},
                                                  "total_amount": {"gte": 0}},
                              })
        self.assertEqual((result["processed"], result["successful"], result["failed"]), (2, 1, 1))
        self.assertEqual(result["quality_score"], 50.0)
        quality = database.fetch_one(
            "SELECT status,metric,details FROM data_quality WHERE run_id=? "
            "AND check_name='record_quality'", (41,))
        self.assertEqual((quality["status"], quality["metric"]), ("warning", 50.0))
        quarantined = database.fetch_one(
            "SELECT validation_errors FROM quarantine WHERE run_id=? AND dataset_id=?",
            (41, dataset["id"]))
        errors = json.loads(quarantined["validation_errors"])
        self.assertIn("Invalid email field: email", errors)
        self.assertIn("Constraint gt failed: quantity", errors)
        self.assertIn("Invalid date field: registration_date", errors)
        self.assertIn("Invalid severity field: severity", errors)
        self.assertIn("Constraint gte failed: total_amount", errors)

    def test_incremental_load_updates_changed_rows_and_is_idempotent(self):
        content = (
            "record_id,updated_at,value\n"
            "A,2025-01-01T00:00:00Z,first\n"
            "B,2025-01-02T00:00:00Z,second\n"
        ).encode()
        dataset, _preview = generic_data.create_uploaded_dataset(
            "incremental.csv", content, "csv")
        generic_data.save_mapping(dataset["id"], {
            "timestamp": "updated_at", "source": "record_id",
            "category": None, "score": None,
        }, ["record_id"])
        first = self._ingest(dataset["id"], batch_size=1, incremental_field="updated_at")
        self.assertEqual((first["processed"], first["stored"]), (2, 2))
        first_watermark = generic_data.database.fetch_one(
            "SELECT watermark,last_key FROM incremental_watermarks WHERE dataset_id=?",
            (dataset["id"],))
        self.assertEqual(first_watermark["last_key"], '["B"]')

        source = Path(dataset["source_uri"])
        source.write_text(
            "record_id,updated_at,value\n"
            "A,2025-01-03T00:00:00Z,changed\n"
            "B,2025-01-02T00:00:00Z,second\n"
            "C,2025-01-04T00:00:00Z,new\n",
            encoding="utf-8")
        second = self._ingest(dataset["id"], batch_size=1, incremental_field="updated_at")
        self.assertEqual((second["processed"], second["stored"]), (2, 3))
        changed = generic_data.dataset_records(dataset["id"], 3)
        self.assertIn({"record_id": "A", "updated_at": "2025-01-03T00:00:00Z",
                       "value": "changed"}, [row["payload"] for row in changed])
        repeated = self._ingest(dataset["id"], batch_size=1, incremental_field="updated_at")
        self.assertEqual((repeated["processed"], repeated["stored"]), (0, 3))

    def test_failed_incremental_run_keeps_watermark_and_quarantines_bad_row(self):
        dataset, _preview = generic_data.create_uploaded_dataset(
            "incremental-failure.csv",
            b"record_id,updated_at,value\nA,2025-01-01T00:00:00Z,good\n", "csv")
        generic_data.save_mapping(dataset["id"], {
            "timestamp": "updated_at", "source": "record_id",
            "category": None, "score": None,
        }, ["record_id"])
        self._ingest(dataset["id"], incremental_field="updated_at")
        watermark_before = database.fetch_one(
            "SELECT watermark,last_key FROM incremental_watermarks WHERE dataset_id=?",
            (dataset["id"],))
        Path(dataset["source_uri"]).write_text(
            "record_id,updated_at,value\nB,2025-01-02T00:00:00Z,\n", encoding="utf-8")
        with self.assertRaisesRegex(ValueError, "Required field is missing: value"):
            self._ingest(dataset["id"], incremental_field="updated_at",
                         quality={"required": ["value"]})
        watermark_after = database.fetch_one(
            "SELECT watermark,last_key FROM incremental_watermarks WHERE dataset_id=?",
            (dataset["id"],))
        self.assertEqual(watermark_after, watermark_before)
        self.assertEqual(database.fetch_one(
            "SELECT COUNT(*) AS n FROM quarantine WHERE dataset_id=? AND run_id=41",
            (dataset["id"],))["n"], 1)

    def test_rest_dataset_uses_json_connector_and_persists_mapping(self):
        with patch.object(generic_data.connectors, "fetch_json_records",
                          return_value=[{"time": "now", "value": 7}]):
            dataset, preview = generic_data.create_rest_dataset(
                "API sample", "https://api.example.test/data")
        self.assertEqual(dataset["source_kind"], "rest")
        self.assertEqual(preview, [{"time": "now", "value": 7}])

    def test_rest_url_guard_blocks_private_hosts_by_default(self):
        with patch.dict(os.environ, {"MINIFLOW_ALLOW_PRIVATE_API": ""}):
            with self.assertRaisesRegex(ValueError, "public IP"):
                generic_data.connectors.validate_api_url("http://127.0.0.1/data")
        with patch.dict(os.environ, {"MINIFLOW_ALLOW_PRIVATE_API": "1"}):
            generic_data.connectors.validate_api_url("http://127.0.0.1/data")

    def test_rest_connector_reads_json_with_explicit_private_api_opt_in(self):
        body = b'[{"source":"sensor-1","value":12}]'

        class JsonHandler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_args):
                pass

        httpd = ThreadingHTTPServer(("127.0.0.1", 0), JsonHandler)
        thread = threading.Thread(target=httpd.serve_forever, daemon=True)
        thread.start()
        try:
            with patch.dict(os.environ, {"MINIFLOW_ALLOW_PRIVATE_API": "1"}):
                records = generic_data.connectors.fetch_json_records(
                    f"http://127.0.0.1:{httpd.server_port}/records")
            self.assertEqual(records, [{"source": "sensor-1", "value": 12}])
        finally:
            httpd.shutdown()
            httpd.server_close()
            thread.join(timeout=2)

    def test_interrupted_generic_run_marks_dataset_failed_on_recovery(self):
        from engine import Engine
        from pipelines import PIPELINES

        dataset, _preview = generic_data.create_uploaded_dataset(
            "interrupted.csv", b"id\n1\n", "csv")
        dataset_id = dataset["id"]
        database.execute("UPDATE datasets SET status='processing' WHERE id=?",
                         (dataset_id,))
        run = database.execute(
            "INSERT INTO runs(pipeline,status,trigger,params,started) "
            "VALUES (?,?,?,?,?)",
            ("generic_ingest", "running", "test",
             json.dumps({"dataset_id": dataset_id}), "2026-01-01 00:00:00"))
        Engine({"generic_ingest": PIPELINES["generic_ingest"]},
               start_scheduler=False)
        recovered = database.fetch_one(
            "SELECT status FROM runs WHERE id=?", (run["lastrowid"],))
        self.assertEqual(recovered["status"], "failed")
        self.assertEqual(generic_data.get_dataset(dataset_id)["status"], "failed")


if __name__ == "__main__":
    unittest.main()
