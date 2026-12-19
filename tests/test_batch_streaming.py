import csv
import json
import os
import shutil
import sqlite3
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from pipelines.batch.extract import extract
from pipelines.streaming.event_processor import normalize_event, validate_event
from pipelines.streaming.checkpoints import get_checkpoint
import db


class KafkaComposeTests(unittest.TestCase):
    def test_kafka_compose_routes_each_advertised_listener(self):
        docker = shutil.which("docker")
        if not docker or subprocess.run(
                [docker, "compose", "version"], capture_output=True, timeout=15).returncode:
            self.skipTest("Docker Compose CLI is unavailable")
        root = Path(__file__).resolve().parents[1]
        config = subprocess.run(
            [docker, "compose", "--env-file", ".env.example", "--profile", "kafka",
             "config", "--format", "json"],
            cwd=root, capture_output=True, text=True, timeout=15)
        self.assertEqual(config.returncode, 0, config.stderr)
        broker = json.loads(config.stdout)["services"]["kafka"]
        command = broker["command"]
        self.assertEqual(command[command.index("--kafka-addr") + 1],
                         "internal://0.0.0.0:9092,external://0.0.0.0:19092")
        self.assertEqual(command[command.index("--advertise-kafka-addr") + 1],
                         "internal://kafka:9092,external://127.0.0.1:19092")
        self.assertEqual([(port["host_ip"], str(port["published"]), port["target"])
                          for port in broker["ports"]], [("127.0.0.1", "19092", 19092)])
        self.assertEqual(broker["profiles"], ["kafka"])
        self.assertTrue(any(volume["source"] == "kafka_data"
                            and volume["target"] == "/var/lib/redpanda/data"
                            for volume in broker["volumes"]))


class BatchStreamingTests(unittest.TestCase):
    def setUp(self):
        self.root = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {
            "DATABASE_URL": "sqlite:///" + (Path(self.root) / "batch.db").as_posix(),
        }))
        db.initialize_schema()

    def test_chunked_csv_extract(self):
        path = Path(self.root) / "records.csv"
        with path.open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=["id", "value"])
            writer.writeheader()
            writer.writerows([{"id": "1", "value": "10"}, {"id": "2", "value": "20"},
                              {"id": "3", "value": "30"}])
        chunks = list(extract({"source": str(path)}, batch_size=2))
        self.assertEqual([len(chunk) for chunk in chunks], [2, 1])

    def test_stream_event_normalization_and_validation(self):
        event = normalize_event(b'{"id": "1", "value": 5}')
        self.assertEqual(event["id"], "1")
        self.assertEqual(validate_event(event, {"required": ["id"]})["value"], 5)
        with self.assertRaises(ValueError):
            validate_event({"value": 5}, {"required": ["id"]})

    def test_kafka_configuration_disabled_by_default(self):
        import kafka
        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_ENABLED": "0",
                "MINIFLOW_KAFKA_BROKERS": ""},
                clear=False):
            with patch("importlib.util.find_spec", return_value=None):
                configuration = kafka.configuration()
            self.assertFalse(configuration["enabled"])
            self.assertFalse(configuration["consumer_available"])
            self.assertEqual(configuration["status"], "disabled")
            with self.assertRaisesRegex(ValueError, "disabled"):
                kafka.validate_configuration()

    def test_kafka_configuration_reports_missing_client(self):
        import kafka
        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_ENABLED": "1",
                "MINIFLOW_KAFKA_BROKERS": "127.0.0.1:19092"},
                clear=False), \
                patch("importlib.util.find_spec", return_value=None):
            configuration = kafka.configuration()
        self.assertEqual(configuration["status"], "client_unavailable")
        self.assertFalse(configuration["producer_available"])
        self.assertFalse(configuration["consumer_available"])

    def test_kafka_event_is_persisted_before_manual_commit_and_is_idempotent(self):
        import kafka

        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_ENABLED": "1",
                "MINIFLOW_KAFKA_EVENT_QUALITY": '{"required":["event_id"]}'},
                clear=False), \
                patch.object(kafka, "validate_configuration", return_value={
                    "topic": "sample.events", "group": "test-group",
                    "brokers": "unused"}):
            runner = kafka.KafkaConsumerRunner(processor=lambda event: event)

        class Message:
            def value(self):
                return b'{"event_id":"evt-1","timestamp":"2026-01-01T00:00:00Z"}'

            def partition(self):
                return 2

            def offset(self):
                return 7

        class Consumer:
            def __init__(self):
                self.commits = 0

            def commit(self, message, asynchronous):
                self.assert_persisted(message)
                if self.commits == 0:
                    progress = db.fetch_one(
                        "SELECT consumer_offset,processed_count FROM stream_progress "
                        "WHERE key='kafka:sample.events:2'")
                    if progress != {"consumer_offset": 0, "processed_count": 1}:
                        raise AssertionError("Persistence metrics must precede offset commit")
                self.commits += 1

            @staticmethod
            def assert_persisted(message):
                row = db.fetch_one(
                    "SELECT source_offset FROM kafka_events "
                    "WHERE topic='sample.events' AND partition_id=?",
                    (message.partition(),))
                if not row:
                    raise AssertionError("Offset committed before event persistence")

        runner.consumer = Consumer()
        message = Message()
        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_EVENT_QUALITY": '{"required":["event_id"]}'},
                clear=False):
            with patch.object(runner, "_persist_event", side_effect=sqlite3.OperationalError("write failed")):
                with self.assertRaisesRegex(sqlite3.OperationalError, "write failed"):
                    runner._handle_message(message)
            self.assertEqual(runner.consumer.commits, 0)
            self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM kafka_dlq")["n"], 0)
            runner._handle_message(message)
            runner._handle_message(message)

        self.assertEqual(runner.consumer.commits, 2)
        self.assertEqual(runner.processed, 1)
        self.assertEqual(runner.duplicates, 1)
        self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM kafka_events")["n"], 1)
        progress = db.fetch_one(
            "SELECT consumer_offset,processed_count FROM stream_progress "
            "WHERE key='kafka:sample.events:2'")
        self.assertEqual(progress, {"consumer_offset": 8, "processed_count": 1})

    def test_invalid_kafka_event_is_quarantined_before_commit_once(self):
        import kafka

        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_ENABLED": "1",
                "MINIFLOW_KAFKA_EVENT_QUALITY": '{"required":["event_id"]}'},
                clear=False), \
                patch.object(kafka, "validate_configuration", return_value={
                    "topic": "sample.events", "group": "test-group",
                    "brokers": "unused"}):
            runner = kafka.KafkaConsumerRunner()

        class Message:
            def value(self):
                return b'{"missing":"required-event-id"}'

            def partition(self):
                return 1

            def offset(self):
                return 4

        class Consumer:
            commits = 0

            def commit(self, message, asynchronous):
                record = db.fetch_one(
                    "SELECT source_offset FROM kafka_dlq "
                    "WHERE topic='sample.events' AND partition_id=1")
                if not record:
                    raise AssertionError("Offset committed before DLQ persistence")
                if self.commits == 0:
                    progress = db.fetch_one(
                        "SELECT consumer_offset,failed_count FROM stream_progress "
                        "WHERE key='kafka:sample.events:1'")
                    if progress != {"consumer_offset": 0, "failed_count": 1}:
                        raise AssertionError("DLQ metrics must precede offset commit")
                self.commits += 1

        runner.consumer = Consumer()
        message = Message()
        with patch.dict(os.environ, {
                "MINIFLOW_KAFKA_EVENT_QUALITY": '{"required":["event_id"]}'},
                clear=False):
            runner._handle_message(message)
            runner._handle_message(message)

        self.assertEqual(runner.consumer.commits, 2)
        self.assertEqual(runner.failed, 2)
        self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM kafka_dlq")["n"], 1)
        progress = db.fetch_one(
            "SELECT consumer_offset,failed_count FROM stream_progress "
            "WHERE key='kafka:sample.events:1'")
        self.assertEqual(progress, {"consumer_offset": 5, "failed_count": 1})

    def test_kafka_commit_failure_replay_is_idempotent(self):
        import kafka

        with patch.dict(os.environ, {"MINIFLOW_KAFKA_ENABLED": "1"}, clear=False), \
                patch.object(kafka, "validate_configuration", return_value={
                    "topic": "sample.events", "group": "test-group",
                    "brokers": "unused"}):
            runner = kafka.KafkaConsumerRunner(processor=lambda event: event)

        class Message:
            def value(self):
                return b'{"event_id":"evt-replay"}'

            def partition(self):
                return 0

            def offset(self):
                return 3

        class Consumer:
            commits = 0

            def commit(self, message, asynchronous):
                self.commits += 1
                if self.commits == 1:
                    raise RuntimeError("temporary commit failure")

        runner.consumer = Consumer()
        message = Message()
        with self.assertRaisesRegex(RuntimeError, "temporary commit failure"):
            runner._handle_message(message)
        progress = db.fetch_one(
            "SELECT consumer_offset,processed_count FROM stream_progress "
            "WHERE key='kafka:sample.events:0'")
        self.assertEqual(progress, {"consumer_offset": 0, "processed_count": 1})
        self.assertEqual(db.fetch_one("SELECT COUNT(*) n FROM kafka_events")["n"], 1)

        runner._handle_message(message)
        self.assertEqual(runner.consumer.commits, 2)
        self.assertEqual(runner.duplicates, 1)
        progress = db.fetch_one(
            "SELECT consumer_offset,processed_count FROM stream_progress "
            "WHERE key='kafka:sample.events:0'")
        self.assertEqual(progress, {"consumer_offset": 4, "processed_count": 1})

    def test_kafka_consumer_close_error_is_reported(self):
        import kafka

        with patch.dict(os.environ, {"MINIFLOW_KAFKA_ENABLED": "1"}, clear=False), \
                patch.object(kafka, "validate_configuration", return_value={
                    "topic": "sample.events", "group": "test-group",
                    "brokers": "unused"}):
            runner = kafka.KafkaConsumerRunner()

        class Consumer:
            def subscribe(self, topics):
                runner.stop_event.set()

            def close(self):
                raise RuntimeError("close failed")

        runner._client = Consumer
        runner._run()

        self.assertEqual(runner.connection_state, "stopped")
        self.assertEqual(runner.last_error, "Kafka consumer close failed: close failed")

    def test_stream_checkpoint_reader_returns_none_for_unknown_source(self):
        checkpoint = get_checkpoint("unknown-batch-stream")
        self.assertEqual(checkpoint["producer_offset"], 0)
