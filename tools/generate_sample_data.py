"""Generate deterministic MiniFlow sample datasets without overwriting by default."""

import argparse
import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path


DEFAULT_SEED = 20250308
CUSTOMER_FIELDS = (
    "customer_id", "first_name", "last_name", "email", "city", "country",
    "registration_date", "status",
)
ORDER_FIELDS = (
    "order_id", "customer_id", "order_date", "product_id", "quantity",
    "unit_price", "total_amount", "status",
)
PRODUCT_FIELDS = (
    "product_id", "product_name", "category", "unit_price", "stock_quantity",
)
CYBER_FIELDS = (
    "event_id", "timestamp", "source_ip", "destination_ip", "event_type",
    "severity", "protocol", "status",
)
REPLAY_FIELDS = (
    "Timestamp", "Source IP Address", "Destination IP Address", "Protocol",
    "Attack Type", "Severity Level", "Anomaly Scores",
)
INCREMENTAL_FIELDS = ("record_id", "updated_at", "source", "value")


def _csv(path, fields, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def _timestamp(index, step_seconds=60):
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    return (start + timedelta(seconds=index * step_seconds)).isoformat().replace("+00:00", "Z")


def _targets(root):
    return [
        root / "raw" / "customers.csv",
        root / "raw" / "orders.csv",
        root / "raw" / "products.json",
        root / "raw" / "cyber_events.csv",
        root / "raw" / "cybersecurity_attacks.csv",
        root / "raw" / "incremental_events.csv",
        root / "raw" / "quality_scenarios" / "customers_missing_email.csv",
        root / "raw" / "quality_scenarios" / "customers_invalid_email.csv",
        root / "raw" / "quality_scenarios" / "customers_invalid_date.csv",
        root / "raw" / "quality_scenarios" / "customers_duplicate.csv",
        root / "raw" / "quality_scenarios" / "orders_invalid_quantity.csv",
        root / "raw" / "quality_scenarios" / "orders_negative_quantity.csv",
        root / "raw" / "quality_scenarios" / "orders_invalid_date.csv",
        root / "raw" / "quality_scenarios" / "orders_unknown_customer.csv",
        root / "raw" / "quality_scenarios" / "products_schema_inconsistent.json",
        root / "streaming" / "streaming_events.jsonl",
        root / "streaming" / "streaming_events_invalid.jsonl",
    ]


def generate(output_dir, customers=20, orders=50, products=8, cyber_events=100,
             streaming_events=100, incremental_events=20, seed=DEFAULT_SEED,
             force=False):
    """Write all generated files beneath output_dir and return paths and counts."""
    counts = {
        "customers": customers, "orders": orders, "products": products,
        "cyber_events": cyber_events, "streaming_events": streaming_events,
        "incremental_events": incremental_events,
    }
    if customers < 1 or products < 1 or any(value < 0 for key, value in counts.items()
                                             if key not in ("customers", "products")):
        raise ValueError("customers and products must be positive; other counts cannot be negative")

    root = Path(output_dir)
    targets = _targets(root)
    existing = [path for path in targets if path.exists()]
    if existing and not force:
        names = ", ".join(str(path) for path in existing)
        raise FileExistsError(f"Refusing to overwrite existing sample files: {names}. Use --force.")

    for directory in (
            root / "raw", root / "raw" / "quality_scenarios", root / "streaming",
            root / "input", root / "output", root / "quarantine", root / "checkpoints"):
        directory.mkdir(parents=True, exist_ok=True)

    rng = random.Random(seed)
    names = (
        ("Avery", "Jordan"), ("Riley", "Morgan"), ("Casey", "Taylor"),
        ("Quinn", "Reese"), ("Skyler", "Cameron"), ("Rowan", "Parker"),
        ("Emery", "Hayden"), ("Finley", "Dakota"), ("Sage", "Robin"),
        ("Alex", "Blake"),
    )
    locations = (
        ("Northport", "Exampleland"), ("Westhaven", "Sample Republic"),
        ("Lakeview", "Test Federation"), ("Eastfield", "Demo Isles"),
    )
    customer_rows = []
    for index in range(customers):
        first, last = names[index % len(names)]
        city, country = locations[index % len(locations)]
        customer_rows.append({
            "customer_id": f"C{index + 1:06d}",
            "first_name": first,
            "last_name": last,
            "email": f"customer{index + 1:06d}@example.invalid",
            "city": city,
            "country": country,
            "registration_date": (datetime(2023, 1, 1) + timedelta(days=index * 13)).date().isoformat(),
            "status": "active" if index % 5 else "inactive",
        })

    product_rows = []
    categories = ("analytics", "storage", "compute", "security")
    for index in range(products):
        product_rows.append({
            "product_id": f"P{index + 1:04d}",
            "product_name": f"Sample {categories[index % len(categories)].title()} {index + 1}",
            "category": categories[index % len(categories)],
            "unit_price": round(9.99 + index * 7.5, 2),
            "stock_quantity": 20 + index * 11,
        })

    order_rows = []
    for index in range(orders):
        customer = customer_rows[rng.randrange(len(customer_rows))]
        product = product_rows[rng.randrange(len(product_rows))]
        quantity = rng.randint(1, 5)
        price = product["unit_price"]
        order_rows.append({
            "order_id": f"O{index + 1:07d}",
            "customer_id": customer["customer_id"],
            "order_date": (datetime(2025, 1, 1) + timedelta(days=index % 90)).date().isoformat(),
            "product_id": product["product_id"],
            "quantity": quantity,
            "unit_price": f"{price:.2f}",
            "total_amount": f"{quantity * price:.2f}",
            "status": ("completed", "processing", "shipped")[index % 3],
        })

    cyber_rows = []
    replay_rows = []
    event_types = ("connection", "authentication", "policy_check", "service_scan")
    severities = ("low", "medium", "high")
    replay_attacks = ("Reconnaissance", "Credential Access", "Service Probe", "Policy Violation")
    protocols = ("TCP", "UDP", "HTTPS")
    for index in range(cyber_events):
        timestamp = _timestamp(index)
        severity = severities[index % len(severities)]
        protocol = protocols[index % len(protocols)]
        attack = replay_attacks[index % len(replay_attacks)]
        src = f"192.0.2.{index % 254 + 1}"
        dst = f"198.51.100.{index % 254 + 1}"
        score = round(15.0 + rng.random() * 84.0, 2)
        cyber_rows.append({
            "event_id": f"CY{index + 1:07d}",
            "timestamp": timestamp,
            "source_ip": src,
            "destination_ip": dst,
            "event_type": event_types[index % len(event_types)],
            "severity": severity,
            "protocol": protocol,
            "status": "observed" if index % 7 else "review",
        })
        replay_rows.append({
            "Timestamp": timestamp,
            "Source IP Address": src,
            "Destination IP Address": dst,
            "Protocol": protocol,
            "Attack Type": attack,
            "Severity Level": severity.title(),
            "Anomaly Scores": f"{score:.2f}",
        })

    stream_rows = []
    for index in range(streaming_events):
        stream_rows.append({
            "event_id": f"SE{index + 1:07d}",
            "timestamp": _timestamp(index, step_seconds=1),
            "source": f"synthetic-device-{index % 12 + 1:02d}",
            "event_type": event_types[index % len(event_types)],
            "severity": severities[index % len(severities)],
            "payload": {
                "sequence": index + 1,
                "measurement": round(10 + rng.random() * 90, 3),
                "synthetic": True,
            },
        })
    incremental_rows = [{
        "record_id": f"INC{index + 1:06d}",
        "updated_at": _timestamp(index, step_seconds=86400),
        "source": f"synthetic-source-{index % 4 + 1:02d}",
        "value": round(100 + rng.random() * 900, 2),
    } for index in range(incremental_events)]
    invalid_stream_event = {
        "event_id": "SE_INVALID",
        "timestamp": "not-a-timestamp",
        "source": "synthetic-device-invalid",
        "event_type": "connection",
        "severity": 7,
        "payload": {"synthetic": True},
    }

    scenario_dir = root / "raw" / "quality_scenarios"
    invalid_email = dict(customer_rows[0], customer_id="C_INVALID_EMAIL", email="not-an-email")
    missing_email = dict(customer_rows[0], customer_id="C_MISSING_EMAIL", email="")
    invalid_date = dict(customer_rows[0], customer_id="C_INVALID_DATE",
                        registration_date="not-a-date")
    duplicate = dict(customer_rows[0])

    def write_scenario(name, fields, rows):
        _csv(scenario_dir / name, fields, rows)

    _csv(root / "raw" / "customers.csv", CUSTOMER_FIELDS, customer_rows)
    _csv(root / "raw" / "orders.csv", ORDER_FIELDS, order_rows)
    (root / "raw" / "products.json").write_text(
        json.dumps(product_rows, indent=2) + "\n", encoding="utf-8")
    _csv(root / "raw" / "cyber_events.csv", CYBER_FIELDS, cyber_rows)
    _csv(root / "raw" / "cybersecurity_attacks.csv", REPLAY_FIELDS, replay_rows)
    _csv(root / "raw" / "incremental_events.csv", INCREMENTAL_FIELDS, incremental_rows)
    write_scenario("customers_missing_email.csv", CUSTOMER_FIELDS, [missing_email])
    write_scenario("customers_invalid_email.csv", CUSTOMER_FIELDS, [invalid_email])
    write_scenario("customers_invalid_date.csv", CUSTOMER_FIELDS, [invalid_date])
    write_scenario("customers_duplicate.csv", CUSTOMER_FIELDS, [duplicate, dict(duplicate)])

    valid_order = dict(order_rows[0]) if order_rows else {
        "order_id": "O0000001", "customer_id": customer_rows[0]["customer_id"],
        "order_date": "2025-01-01", "product_id": product_rows[0]["product_id"],
        "quantity": 1, "unit_price": f"{product_rows[0]['unit_price']:.2f}",
        "total_amount": f"{product_rows[0]['unit_price']:.2f}", "status": "completed",
    }
    write_scenario("orders_invalid_quantity.csv", ORDER_FIELDS,
                   [dict(valid_order, order_id="O_BAD_TYPE", quantity="not-a-number")])
    write_scenario("orders_negative_quantity.csv", ORDER_FIELDS,
                   [dict(valid_order, order_id="O_NEGATIVE", quantity=-2)])
    write_scenario("orders_invalid_date.csv", ORDER_FIELDS,
                   [dict(valid_order, order_id="O_BAD_DATE", order_date="2025-99-99")])
    write_scenario("orders_unknown_customer.csv", ORDER_FIELDS,
                   [dict(valid_order, order_id="O_UNKNOWN_CUSTOMER", customer_id="C999999")])
    inconsistent = [dict(product_rows[0], unexpected_attribute="schema-drift")]
    (scenario_dir / "products_schema_inconsistent.json").write_text(
        json.dumps(inconsistent, indent=2) + "\n", encoding="utf-8")

    stream_path = root / "streaming" / "streaming_events.jsonl"
    with stream_path.open("w", encoding="utf-8", newline="\n") as handle:
        for event in stream_rows:
            handle.write(json.dumps(event, sort_keys=True, separators=(",", ":")) + "\n")
    invalid_stream_path = root / "streaming" / "streaming_events_invalid.jsonl"
    invalid_stream_path.write_text(
        json.dumps(invalid_stream_event, sort_keys=True, separators=(",", ":")) + "\n",
        encoding="utf-8")

    return {"files": targets, "counts": counts}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output-dir", type=Path,
                        default=Path(__file__).resolve().parents[1] / "data")
    parser.add_argument("--customers", type=int, default=20)
    parser.add_argument("--orders", type=int, default=50)
    parser.add_argument("--products", type=int, default=8)
    parser.add_argument("--cyber-events", type=int, default=100)
    parser.add_argument("--streaming-events", type=int, default=100)
    parser.add_argument("--incremental-events", type=int, default=20)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--force", action="store_true",
                        help="Overwrite only the known generated sample files")
    args = parser.parse_args(argv)
    result = generate(
        args.output_dir, customers=args.customers, orders=args.orders,
        products=args.products, cyber_events=args.cyber_events,
        streaming_events=args.streaming_events,
        incremental_events=args.incremental_events, seed=args.seed, force=args.force)
    print("Generated sample files under", args.output_dir)
    print("Counts:", json.dumps(result["counts"], sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
