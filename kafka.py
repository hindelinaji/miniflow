"""Optional real Kafka connector for MiniFlow Streaming."""
import importlib.util
import json
import os
import threading
import time

import db
from pipelines.streaming.event_processor import validate_event
from quality import validate_spec


def enabled():
    return os.environ.get("MINIFLOW_KAFKA_ENABLED", "0") == "1"


def configuration():
    brokers = os.environ.get("MINIFLOW_KAFKA_BROKERS", "")
    client_available = _client_available()
    if not enabled():
        status = "disabled"
    elif not brokers:
        status = "missing_brokers"
    elif not client_available:
        status = "client_unavailable"
    else:
        status = "configured"
    return {
        "enabled": enabled(),
        "brokers": brokers,
        "group": os.environ.get("MINIFLOW_KAFKA_GROUP", "miniflow"),
        "topic": os.environ.get("MINIFLOW_KAFKA_TOPIC", "miniflow.events"),
        "producer_available": client_available,
        "consumer_available": client_available,
        "credentials_configured": bool(
            os.environ.get("MINIFLOW_KAFKA_USERNAME")
            and os.environ.get("MINIFLOW_KAFKA_PASSWORD")),
        "status": status,
    }


def validate_configuration():
    cfg = configuration()
    if not cfg["enabled"]:
        raise ValueError("Kafka is disabled")
    if not cfg["brokers"]:
        raise ValueError("MINIFLOW_KAFKA_BROKERS is required")
    if not cfg["topic"]:
        raise ValueError("MINIFLOW_KAFKA_TOPIC is required")
    if not cfg["consumer_available"]:
        raise ValueError(
            "No Kafka Python client is installed; add confluent-kafka or kafka-python")
    return cfg


def _client_available():
    return importlib.util.find_spec("confluent_kafka") is not None


class KafkaConsumerRunner:
    """Real confluent-kafka consumer with manual commits and persisted DLQ."""

    def __init__(self, processor=None):
        cfg = validate_configuration()
        self.topic = cfg["topic"]
        self.group = cfg["group"]
        self.brokers = cfg["brokers"]
        self.processor = processor or validate_event
        self.stop_event = threading.Event()
        self.thread = None
        self.consumer = None
        self.connection_state = "stopped"
        self.received = 0
        self.processed = 0
        self.failed = 0
        self.duplicates = 0
        self.total_latency_ms = 0
        self.started_at = time.monotonic()
        self.last_error = None

    def _client(self):
        try:
            import confluent_kafka
        except ImportError as exc:
            raise RuntimeError("Install confluent-kafka to enable Kafka consumption") from exc
        settings = {
            "bootstrap.servers": self.brokers,
            "group.id": self.group,
            "enable.auto.commit": False,
            "auto.offset.reset": os.environ.get(
                "MINIFLOW_KAFKA_AUTO_OFFSET_RESET", "earliest"),
        }
        security_protocol = os.environ.get("MINIFLOW_KAFKA_SECURITY_PROTOCOL")
        if security_protocol:
            settings["security.protocol"] = security_protocol
        sasl_mechanism = os.environ.get("MINIFLOW_KAFKA_SASL_MECHANISM")
        if sasl_mechanism:
            settings["sasl.mechanism"] = sasl_mechanism
        username = os.environ.get("MINIFLOW_KAFKA_USERNAME")
        password = os.environ.get("MINIFLOW_KAFKA_PASSWORD")
        if username:
            settings["sasl.username"] = username
        if password:
            settings["sasl.password"] = password
        ca_location = os.environ.get("MINIFLOW_KAFKA_SSL_CA_LOCATION")
        if ca_location:
            settings["ssl.ca.location"] = ca_location
        return confluent_kafka.Consumer(settings)

    def start(self):
        if self.thread and self.thread.is_alive():
            raise RuntimeError("Kafka consumer is already running")
        self.stop_event.clear()
        self.thread = threading.Thread(
            target=self._run, name=f"miniflow-kafka-{self.topic}", daemon=True)
        self.thread.start()
        return self.status()

    def stop(self):
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=10)
        return self.status()

    def _run(self):
        reconnect_seconds = max(
            0.1, float(os.environ.get("MINIFLOW_KAFKA_RECONNECT_SECONDS", "2")))
        while not self.stop_event.is_set():
            try:
                self.connection_state = "connecting"
                self.consumer = self._client()
                self.consumer.subscribe([self.topic])
                while not self.stop_event.is_set():
                    message = self.consumer.poll(timeout=0.5)
                    if message is None:
                        self.connection_state = "connected"
                        continue
                    if message.error():
                        self.last_error = str(message.error())
                        raise RuntimeError(self.last_error)
                    self.connection_state = "connected"
                    self._handle_message(message)
            except Exception as exc:
                self.last_error = str(exc)
            finally:
                if self.consumer:
                    try:
                        self.consumer.close()
                    except Exception as exc:
                        self.last_error = f"Kafka consumer close failed: {exc}"
                    self.consumer = None
            if not self.stop_event.is_set():
                self.connection_state = "reconnecting"
                self.stop_event.wait(reconnect_seconds)
        self.connection_state = "stopped"

    def _handle_message(self, message):
        self.received += 1
        started = time.monotonic()
        try:
            quality = json.loads(os.environ.get("MINIFLOW_KAFKA_EVENT_QUALITY", "{}"))
            validate_spec(quality)
            try:
                event = validate_event(message.value(), quality)
                if self.processor is not validate_event:
                    event = self.processor(event)
                if not isinstance(event, dict):
                    raise ValueError("Kafka event processor must return an object")
                payload = json.dumps(event, ensure_ascii=False, allow_nan=False)
            except (ValueError, TypeError) as exc:
                self.failed += 1
                self.last_error = str(exc)
                self._dead_letter(message, exc)
                self._commit(message)
                self._record_progress(message, committed=True)
                return
            inserted = self._persist_event(message, event, payload)
            self._commit(message)
            if inserted:
                self.processed += 1
            else:
                self.duplicates += 1
            self._record_progress(message, committed=True)
        finally:
            self.total_latency_ms += int((time.monotonic() - started) * 1000)

    def _update_progress(self, con, message, processed=0, failed=0, committed=False):
        offset = message.offset() + 1
        key = f"kafka:{self.topic}:{message.partition()}"
        maximum = "GREATEST" if db.is_postgres() else "MAX"
        con.execute(
            "INSERT INTO stream_progress(key,generation,producer_offset,"
            "consumer_offset,processed_count,failed_count,updated_at,source_signature)"
            " VALUES (?,1,?,?,?,?,?,?) ON CONFLICT(key) DO UPDATE SET "
            f"producer_offset={maximum}(stream_progress.producer_offset,excluded.producer_offset),"
            f"consumer_offset={maximum}(stream_progress.consumer_offset,excluded.consumer_offset),"
            "processed_count=stream_progress.processed_count+excluded.processed_count,"
            "failed_count=stream_progress.failed_count+excluded.failed_count,"
            "updated_at=excluded.updated_at,source_signature=excluded.source_signature",
            (key, offset, offset if committed else 0, processed, failed,
             db.utc_now(), self.group))

    def _record_progress(self, message, committed=False):
        with db.transaction(immediate=True) as con:
            self._update_progress(con, message, committed=committed)

    def _persist_event(self, message, event, payload):
        raw = message.value()
        original = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else str(raw)
        event_id = event.get("event_id")
        event_timestamp = event.get("timestamp")
        with db.transaction(immediate=True) as con:
            result = con.execute(
                "INSERT INTO kafka_events(topic,partition_id,source_offset,event_id,"
                "event_timestamp,original_event,event_payload,processed_at)"
                " VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(topic,partition_id,source_offset)"
                " DO NOTHING",
                (self.topic, message.partition(), message.offset(),
                 None if event_id is None else str(event_id),
                 None if event_timestamp is None else str(event_timestamp),
                 original, payload, db.utc_now()))
            if result.rowcount:
                self._update_progress(con, message, processed=1)
            return bool(result.rowcount)

    def _commit(self, message):
        if not self.consumer:
            return
        self.consumer.commit(message=message, asynchronous=False)

    def _dead_letter(self, message, exc):
        value = message.value()
        original = value.decode("utf-8", "replace") if value else ""
        partition, offset = message.partition(), message.offset()
        with db.transaction(immediate=True) as con:
            exists = con.execute(
                "SELECT 1 FROM kafka_dlq WHERE topic=? AND partition_id=? "
                "AND source_offset=? LIMIT 1",
                (self.topic, partition, str(offset))).fetchone()
            if not exists:
                con.execute(
                    "INSERT INTO kafka_dlq(topic,partition_id,source_offset,"
                    "original_event,error,retry_count,status,created_at)"
                    " VALUES (?,?,?,?,?,?,?,?)",
                    (self.topic, partition, str(offset), original,
                     str(exc), 0, "open", db.utc_now()))
                self._update_progress(con, message, failed=1)

    def status(self):
        running = bool(self.thread and self.thread.is_alive())
        dlq = db.fetch_one(
            "SELECT COUNT(*) n FROM kafka_dlq WHERE topic=? AND status='open'",
            (self.topic,))
        average_latency = (
            round(self.total_latency_ms / self.received, 2)
            if self.received else 0)
        elapsed = max(time.monotonic() - self.started_at, 0.001)
        return {
            "enabled": bool(os.environ.get("MINIFLOW_KAFKA_ENABLED") == "1"),
            "running": running,
            "connection_state": self.connection_state,
            "topic": self.topic,
            "group": self.group,
            "received": self.received,
            "processed": self.processed,
            "failed": self.failed,
            "duplicates": self.duplicates,
            "dlq_size": int(dlq["n"] if dlq else 0),
            "average_latency_ms": average_latency,
            "throughput_per_second": round(self.received / elapsed, 2),
            "last_error": self.last_error,
        }
