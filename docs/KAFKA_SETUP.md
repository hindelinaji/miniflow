# Kafka Setup

## Install

    python -m pip install -r requirements-kafka.txt

## Docker

    docker compose --profile kafka up -d kafka

The Compose service is loopback-published on port 19092 and uses a persistent Kafka volume.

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

Start and stop the consumer through `/api/kafka/start` and `/api/kafka/stop`, or through **Streaming → Kafka**. A valid event is inserted into `kafka_events` before its broker offset is manually committed. Invalid events are inserted idempotently into `kafka_dlq` before their offsets are committed. Persisted processing counters are updated atomically with the event/DLQ row. `stream_progress.consumer_offset` advances after the broker commit succeeds. A replay after a failed commit is safe because event uniqueness is `(topic, partition_id, source_offset)`.

The Kafka screen shows consumer status, accepted and rejected event counts, and latest activity. For diagnostics, inspect broker and consumer configuration with `GET /api/kafka`, persisted valid events with `GET /api/kafka/events?limit=100` (1–200), and rejected events with `GET /api/kafka/dlq`. These APIs use the application's normal local session/authentication hook.

The status value distinguishes `disabled`, `missing_brokers`, `client_unavailable`, and `configured`; `configured` means the requested settings and client are present, not that a broker connection has succeeded.

Focused mock tests verify that persistence precedes manual commit, progress advances only after commit success, redelivery is idempotent, rejected messages reach the DLQ, and event listing is bounded. These tests do **not** substitute for broker integration. No end-to-end publish/consume, broker reconnect, or broker shutdown is claimed without a real Kafka broker and installed client.
