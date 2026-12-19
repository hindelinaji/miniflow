import csv
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import connectors
import db
import pipelines
from pipelines.batch.extract import extract
from streaming import validate_replay_source
from tools.generate_sample_data import generate


class SampleDataTests(unittest.TestCase):
    def test_generation_is_deterministic_and_respects_requested_counts(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = root / "first"
            second = root / "second"
            generate(first, customers=4, orders=7, products=3, cyber_events=5,
                     streaming_events=6, seed=17)
            generate(second, customers=4, orders=7, products=3, cyber_events=5,
                     streaming_events=6, seed=17)
            paths = (
                "raw/customers.csv", "raw/orders.csv", "raw/products.json",
                "raw/cyber_events.csv", "raw/cybersecurity_attacks.csv",
                "raw/incremental_events.csv", "streaming/streaming_events.jsonl",
                "streaming/streaming_events_invalid.jsonl",
            )
            for relative in paths:
                self.assertEqual((first / relative).read_bytes(),
                                 (second / relative).read_bytes())

            with (first / "raw" / "customers.csv").open(newline="", encoding="utf-8") as handle:
                customers = list(csv.DictReader(handle))
            with (first / "raw" / "orders.csv").open(newline="", encoding="utf-8") as handle:
                orders = list(csv.DictReader(handle))
            self.assertEqual(len(customers), 4)
            self.assertEqual(len(orders), 7)
            self.assertTrue({row["customer_id"] for row in orders}.issubset(
                {row["customer_id"] for row in customers}))

    def test_generator_refuses_overwrite_unless_explicitly_forced(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate(root, customers=1, orders=0, products=1, cyber_events=0,
                     streaming_events=0)
            target = root / "raw" / "customers.csv"
            original = target.read_bytes()
            with self.assertRaises(FileExistsError):
                generate(root, customers=2, orders=0, products=1, cyber_events=0,
                         streaming_events=0)
            self.assertEqual(target.read_bytes(), original)
            (root / "raw" / "unrelated.txt").write_text("preserve", encoding="utf-8")
            generate(root, customers=2, orders=0, products=1, cyber_events=0,
                     streaming_events=0, force=True)
            with target.open(newline="", encoding="utf-8") as handle:
                self.assertEqual(len(list(csv.DictReader(handle))), 2)
            self.assertEqual((root / "raw" / "unrelated.txt").read_text(encoding="utf-8"),
                             "preserve")

    def test_files_are_readable_by_existing_batch_and_replay_readers(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate(root, customers=3, orders=5, products=2, cyber_events=4,
                     streaming_events=3)
            chunks = list(extract({"source": str(root / "raw" / "orders.csv")}, batch_size=2))
            self.assertEqual([len(chunk) for chunk in chunks], [2, 2, 1])
            self.assertEqual(len(list(connectors.iter_file_records(
                root / "raw" / "products.json", "json"))), 2)
            replay_path = root / "raw" / "cybersecurity_attacks.csv"
            validate_replay_source(replay_path)
            replay_chunks = list(extract({"source": str(replay_path)}, batch_size=2))
            self.assertEqual(sum(map(len, replay_chunks)), 4)

            events = (root / "streaming" / "streaming_events.jsonl").read_text(
                encoding="utf-8").splitlines()
            self.assertEqual(len(events), 3)
            self.assertTrue(all(isinstance(json.loads(line), dict) for line in events))
            invalid_event = json.loads(
                (root / "streaming" / "streaming_events_invalid.jsonl").read_text(
                    encoding="utf-8"))
            from quality import validate_record
            with self.assertRaisesRegex(ValueError, "Invalid timestamp field"):
                validate_record(invalid_event, {
                    "required": ["event_id", "timestamp", "source", "event_type", "severity"],
                    "types": {
                        "event_id": "str", "timestamp": "timestamp", "source": "str",
                        "event_type": "str", "severity": "str",
                    },
                })

            with (root / "raw" / "incremental_events.csv").open(
                    newline="", encoding="utf-8") as handle:
                incremental = list(csv.DictReader(handle))
            self.assertEqual(len(incremental), 20)
            self.assertEqual(sorted(row["updated_at"] for row in incremental),
                             [row["updated_at"] for row in incremental])

    def test_quality_scenarios_are_separate_and_cover_invalid_cases(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            generate(root, customers=2, orders=1, products=1, cyber_events=0,
                     streaming_events=0)
            scenarios = root / "raw" / "quality_scenarios"
            with (scenarios / "orders_negative_quantity.csv").open(
                    newline="", encoding="utf-8") as handle:
                negative = next(csv.DictReader(handle))
            self.assertEqual(negative["quantity"], "-2")
            with (scenarios / "orders_unknown_customer.csv").open(
                    newline="", encoding="utf-8") as handle:
                unknown = next(csv.DictReader(handle))
            self.assertEqual(unknown["customer_id"], "C999999")
            inconsistent = json.loads(
                (scenarios / "products_schema_inconsistent.json").read_text(encoding="utf-8"))
            self.assertIn("unexpected_attribute", inconsistent[0])
            with (scenarios / "customers_duplicate.csv").open(
                    newline="", encoding="utf-8") as handle:
                self.assertEqual(len(list(csv.DictReader(handle))), 2)

    def test_existing_incremental_watermark_helper_persists_values(self):
        from pipelines.batch.incremental import get_watermark, set_watermark

        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "watermarks.db"
            with patch.dict(os.environ, {"DATABASE_URL": "sqlite:///" + path.as_posix()}):
                db.initialize_schema()
                self.assertEqual(get_watermark("sample-incremental"),
                                 {"watermark": None, "last_key": None})
                set_watermark("sample-incremental", "2025-01-03T00:00:00Z", "INC000003")
                self.assertEqual(get_watermark("sample-incremental"), {
                    "watermark": "2025-01-03T00:00:00Z", "last_key": "INC000003",
                })

    def test_existing_engine_runs_etl_elt_and_csv_replay_on_samples(self):
        from engine import Engine

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            data_root = root / "data"
            generate(data_root, customers=2, orders=2, products=1, cyber_events=4,
                     streaming_events=3)
            source = data_root / "raw" / "cybersecurity_attacks.csv"
            env = {
                "DATABASE_URL": "sqlite:///" + (root / "app.db").as_posix(),
                "WAREHOUSE_DATABASE_URL": "sqlite:///" + (root / "warehouse.db").as_posix(),
                "ASSETS_DATABASE_URL": "sqlite:///" + (root / "assets.db").as_posix(),
                "PROJECT_DIR": str(root), "DATASET_PATH": str(source),
                "DATA_UPLOAD_DIR": str(root / "uploads"),
            }
            with patch.dict(os.environ, env):
                engine = Engine(pipelines.PIPELINES, start_scheduler=False)
                self.addCleanup(engine.shutdown)
                for pipeline, expected_count in (
                        ("etl_cyber", ("clean_attacks", "warehouse")),
                        ("elt_cyber", ("clean_attacks_elt", "main"))):
                    run_id = engine.trigger(pipeline)
                    deadline = time.monotonic() + 120
                    while time.monotonic() < deadline:
                        run = db.fetch_one("SELECT status FROM runs WHERE id=?", (run_id,))
                        if run and run["status"] in {"success", "failed", "stopped"}:
                            break
                        time.sleep(0.03)
                    self.assertEqual(run["status"], "success")
                    table, database = expected_count
                    self.assertEqual(
                        db.fetch_one(f"SELECT COUNT(*) AS n FROM {table}",
                                     database=database)["n"], 4)

                stream_id = engine.trigger(
                    "stream_cyber", params={"limit": 3, "batch_size": 2, "interval": 0.05})
                deadline = time.monotonic() + 120
                while time.monotonic() < deadline:
                    run = db.fetch_one("SELECT status FROM runs WHERE id=?", (stream_id,))
                    if run and run["status"] in {"success", "failed", "stopped"}:
                        break
                    time.sleep(0.03)
                self.assertEqual(run["status"], "success")
                self.assertEqual(db.fetch_one(
                    "SELECT COUNT(*) AS n FROM stream_events WHERE run_id=?",
                    (stream_id,))["n"], 3)

    def test_engine_sample_workflows_persist_outputs_quality_and_watermarks(self):
        from engine import Engine
        from sample_demos import ensure_sample_dataset

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            env = {
                "DATABASE_URL": "sqlite:///" + (root / "app.db").as_posix(),
                "WAREHOUSE_DATABASE_URL": "sqlite:///" + (root / "warehouse.db").as_posix(),
                "ASSETS_DATABASE_URL": "sqlite:///" + (root / "assets.db").as_posix(),
                "PROJECT_DIR": str(root), "DATASET_PATH": "",
                "DATA_UPLOAD_DIR": str(root / "uploads"),
            }
            with patch.dict(os.environ, env):
                engine = Engine(pipelines.PIPELINES, start_scheduler=False)
                self.addCleanup(engine.shutdown)

                def complete(pipeline, params=None):
                    run_id = engine.trigger(pipeline, params=params or {})
                    deadline = time.monotonic() + 120
                    while time.monotonic() < deadline:
                        run = db.fetch_one("SELECT status FROM runs WHERE id=?", (run_id,))
                        if run and run["status"] in {"success", "failed", "stopped"}:
                            break
                        time.sleep(0.03)
                    self.assertEqual(run["status"], "success", engine.run_detail(run_id))
                    return run_id, engine.run_detail(run_id)

                _etl_id, etl_detail = complete("sample_customers_orders_etl")
                self.assertEqual(etl_detail["tasks"][0]["metrics"]["output_rows"], 50)
                _elt_id, elt_detail = complete("sample_products_orders_elt")
                self.assertEqual(elt_detail["tasks"][-1]["metrics"]["output_rows"], 50)

                quality_id, quality_detail = complete("sample_data_quality")
                quality_metrics = quality_detail["tasks"][0]["metrics"]
                self.assertEqual(quality_metrics["quarantined"], 10)
                self.assertEqual(db.fetch_one(
                    "SELECT metric FROM data_quality WHERE run_id=? AND check_name='record_quality'",
                    (quality_id,))["metric"], 88.64)
                self.assertEqual(db.fetch_one(
                    "SELECT COUNT(*) AS n FROM quarantine WHERE run_id=?",
                    (quality_id,))["n"], 10)
                self.assertEqual(db.fetch_one(
                    "SELECT COUNT(*) AS n FROM lineage WHERE run_id=?",
                    (quality_id,))["n"], 3)

                incremental = ensure_sample_dataset("incremental_events")
                first_id, first_detail = complete(
                    "generic_ingest", {"dataset_id": incremental["id"],
                                       "incremental_field": "updated_at"})
                self.assertEqual(first_detail["tasks"][0]["metrics"]["processed"], 20)
                _second_id, second_detail = complete(
                    "generic_ingest", {"dataset_id": incremental["id"],
                                       "incremental_field": "updated_at"})
                self.assertEqual(second_detail["tasks"][0]["metrics"]["processed"], 0)
                self.assertEqual(db.fetch_one(
                    "SELECT row_count FROM datasets WHERE id=?",
                    (incremental["id"],))["row_count"], 20)
                self.assertEqual(db.fetch_one(
                    "SELECT COUNT(*) AS n FROM dataset_ingestions WHERE run_id=?",
                    (first_id,))["n"], 1)

                _stream_id, stream_detail = complete(
                    "stream_cyber", {"source_id": "cybersecurity_attacks",
                                     "limit": 4, "batch_size": 2, "interval": 0.05})
                self.assertEqual(stream_detail["tasks"][0]["metrics"]["processed"], 4)


if __name__ == "__main__":
    unittest.main()
