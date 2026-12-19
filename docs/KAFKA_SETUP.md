# Kafka Setup

## Install

    python -m pip install -r requirements-kafka.txt

## Docker

    docker compose --profile kafka config --quiet
    docker compose --profile kafka up -d --wait kafka

Clients running on the host bootstrap at `127.0.0.1:19092` and receive that same address in broker metadata. Clients on the Compose network use `kafka:9092` for both bootstrap and metadata. The external listener is published on host loopback only.

`docker compose up` applies the listener configuration to the service and reuses its Kafka data volume. Existing topics and consumer group offsets are stored in that volume. Use `docker compose --profile kafka stop kafka` to stop the broker while keeping its data.

With the optional client installed, check the address advertised to the host before publishing a sample:

```powershell
python -B -c "from confluent_kafka.admin import AdminClient; m = AdminClient({'bootstrap.servers': '127.0.0.1:19092'}).list_topics(timeout=10); print([(b.host, b.port) for b in m.brokers.values()])"
```

The single broker should report `[('127.0.0.1', 19092)]`.

## Environment

- `MINIFLOW_KAFKA_ENABLED=1`
- `MINIFLOW_KAFKA_BROKERS=127.0.0.1:19092`
- `MINIFLOW_KAFKA_TOPIC=miniflow.events`
- `MINIFLOW_KAFKA_GROUP=miniflow`
- `MINIFLOW_KAFKA_AUTO_OFFSET_RESET=earliest`

Optional SASL/SSL variables:

- `MINIFLOW_KAFKA_SECURITY_PROTOCOL`
- `MINIFLOW_KAFKA_SASL_MECHANISM`
- `MINIFLOW_KAFKA_USERNAME`
- `MINIFLOW_KAFKA_PASSWORD`
- `MINIFLOW_KAFKA_SSL_CA_LOCATION`

## Runtime

The implementation uses `confluent-kafka`; the optional dependency is declared in `requirements-kafka.txt`. Client availability checks the exact module imported by the consumer, not MiniFlow's local `kafka.py` module.

Start and stop the consumer through `/api/kafka/start` and `/api/kafka/stop`, or through **Streaming → Kafka**. Starting the consumer only subscribes to the configured topic; it does not produce messages. On the Kafka screen, click **Publish sample events** to send up to ten test messages and see accepted events appear in the live status and event table. You can also send messages using another producer. A valid event is inserted into `kafka_events` before its broker offset is manually committed. Invalid events are inserted idempotently into `kafka_dlq` before their offsets are committed. Persisted processing counters are updated atomically with the event/DLQ row. `stream_progress.consumer_offset` advances after the broker commit succeeds. A replay after a failed commit is safe because event uniqueness is `(topic, partition_id, source_offset)`.

The Kafka screen shows connection state, received/accepted/rejected/duplicate counters, the latest activity, consumer errors, and recent accepted events. If it remains in `reconnecting`, check the displayed error, verify the broker is running and reachable at the configured address, and ensure the topic exists. For diagnostics, inspect broker and consumer configuration with `GET /api/kafka`, persisted valid events with `GET /api/kafka/events?limit=100` (1–200), and rejected events with `GET /api/kafka/dlq`. These APIs use the application's normal local session/authentication hook.

The status value distinguishes `disabled`, `missing_brokers`, `client_unavailable`, and `configured`; `configured` means the requested settings and client are present, not that a broker connection has succeeded.

Focused mock tests verify that persistence precedes manual commit, progress advances only after commit success, redelivery is idempotent, rejected messages reach the DLQ, and event listing is bounded. These tests do **not** substitute for broker integration. No end-to-end publish/consume, broker reconnect, or broker shutdown is claimed without a real Kafka broker and installed client.
