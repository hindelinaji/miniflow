"""Publish the generated JSONL sample events to a Kafka-compatible topic."""

import argparse
import json
import os
from pathlib import Path


def publish(path, brokers, topic, limit=0):
    if limit < 0:
        raise ValueError("Publish limit cannot be negative")
    if not brokers or not topic:
        raise ValueError("Kafka brokers and topic are required")
    try:
        from confluent_kafka import Producer
    except ImportError as exc:
        raise RuntimeError(
            "Kafka publishing requires the optional confluent-kafka package "
            "(install requirements-kafka.txt)") from exc

    failures = []

    def delivered(error, _message):
        if error is not None:
            failures.append(str(error))

    producer = Producer({"bootstrap.servers": brokers})
    count = 0
    with Path(path).open(encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            if limit and count >= limit:
                break
            event = json.loads(line)
            if not isinstance(event, dict):
                raise ValueError(f"JSONL line {line_number} is not a JSON object")
            producer.produce(topic, value=line.rstrip("\r\n").encode("utf-8"),
                             on_delivery=delivered)
            producer.poll(0)
            count += 1
    pending = producer.flush(30)
    if pending:
        raise TimeoutError(f"{pending} Kafka message(s) were not delivered before timeout")
    if failures:
        raise RuntimeError("Kafka delivery failed: " + "; ".join(failures))
    return count


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--file", type=Path,
                        default=Path(__file__).resolve().parents[1]
                        / "data" / "streaming" / "streaming_events.jsonl")
    parser.add_argument("--brokers", default=os.environ.get(
        "MINIFLOW_KAFKA_BROKERS", "localhost:19092"))
    parser.add_argument("--topic", default=os.environ.get(
        "MINIFLOW_KAFKA_TOPIC", "miniflow.events"))
    parser.add_argument("--limit", type=int, default=0,
                        help="Maximum number of events; zero publishes all events")
    args = parser.parse_args(argv)
    if args.limit < 0:
        parser.error("--limit cannot be negative")
    count = publish(args.file, args.brokers, args.topic, args.limit)
    print(f"Published {count} event(s) to {args.topic} at {args.brokers}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
