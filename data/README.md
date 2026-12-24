# MiniFlow sample data

These are synthetic, deterministic examples for trying MiniFlow's existing
Batch, ETL/ELT, Streaming, generic ingestion, and optional Kafka paths. No
processing engine was copied or replaced to create these files.

## Files and columns

| File | Contents |
|---|---|
| `raw/customers.csv` | Clean customers: `customer_id`, `first_name`, `last_name`, `email`, `city`, `country`, `registration_date`, `status`. Addresses use the reserved `.invalid` domain. |
| `raw/orders.csv` | Clean orders: `order_id`, `customer_id`, `order_date`, `product_id`, `quantity`, `unit_price`, `total_amount`, `status`. IDs refer to the clean customer and product files. |
| `raw/products.json` | A JSON array of products: `product_id`, `product_name`, `category`, `unit_price`, `stock_quantity`. |
| `raw/cyber_events.csv` | Cyber events using the requested generic schema: `event_id`, `timestamp`, `source_ip`, `destination_ip`, `event_type`, `severity`, `protocol`, `status`. IPs are reserved documentation addresses. |
| `raw/cybersecurity_attacks.csv` | Compatibility input for MiniFlow's existing `etl_cyber`, `elt_cyber`, and CSV Replay pipelines. It uses `Timestamp`, `Source IP Address`, `Destination IP Address`, `Protocol`, `Attack Type`, `Severity Level`, `Anomaly Scores`. This additional file is needed because those existing pipelines do not consume the generic cyber-events column names. |
| `raw/incremental_events.csv` | Ordered source records with `record_id`, `updated_at`, `source`, and `value` for incremental-consumer experiments. |
| `raw/quality_scenarios/` | Separate intentionally invalid CSV/JSON inputs. Their file names describe the scenario. |
| `streaming/streaming_events.jsonl` | One JSON object per line, with `event_id`, `timestamp`, `source`, `event_type`, `severity`, and nested `payload`. Suitable for event normalization and the Kafka producer helper; CSV Replay instead consumes the compatibility CSV above. |
| `streaming/streaming_events_invalid.jsonl` | One synthetic event with an invalid timestamp and severity type, for exercising a configured event quality contract. |

Default generated counts are 20 customers, 50 orders, 8 products, 100 cyber
events, 20 incremental events, and 100 streaming events. Clean orders refer
only to generated customers and products. All timestamps start from fixed UTC
dates; a fixed seed makes repeated generation reproducible.

## Directories

- `raw/`: source files; `quality_scenarios/` contains invalid examples.
- `streaming/`: JSONL events for replay/producer examples.
- `input/`: optional user-provided inputs.
- `output/`: reserved for user/demo outputs; the generator does not fabricate
  run results here.
- `quarantine/`: reserved for user-managed exports. MiniFlow persists its
  runtime validation errors in its database.
- `checkpoints/`: reserved for user-managed exports. Runtime stream checkpoints
  are persisted by MiniFlow in its database.

The sample generator creates all these directories but does not clear
`input/`, `output/`, `quarantine/`, or `checkpoints/`.

## Regenerate

From the repository root in PowerShell:

```powershell
python -B tools\generate_sample_data.py
python -B tools\generate_sample_data.py --output-dir .\data-copy --customers 10 --orders 25 --products 4 --cyber-events 30 --incremental-events 10 --streaming-events 30 --seed 123
```

By default, generation refuses to overwrite any known generated file. To
replace those generated sample files explicitly, use `--force`. Unrelated
files and the output/checkpoint/quarantine directories are preserved.

## Batch and ETL/ELT demos

The existing generic ingestion path accepts CSV and JSON files, including the
clean customer/order CSVs and `products.json`. In the MiniFlow dashboard, open
**Data import**, upload a CSV or JSON file, then ingest the resulting dataset.
JSONL is not an accepted generic upload format.

For the built-in ETL/ELT DAGs, run MiniFlow with the compatibility CSV selected:

```powershell
$env:DATASET_PATH = (Resolve-Path .\data\raw\cybersecurity_attacks.csv).Path
python -B run.py
```

In another PowerShell window, trigger either actual engine pipeline:

```powershell
$body = '{"pipeline":"etl_cyber","params":{"error_policy":"continue"}}'
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8090/api/trigger -ContentType 'application/json' -Body $body

$body = '{"pipeline":"elt_cyber","params":{"error_policy":"continue"}}'
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8090/api/trigger -ContentType 'application/json' -Body $body
```

Both DAGs persist their results in MiniFlow's configured databases and run
history; ETL staging files are scoped below the configured project data
directory. They do not automatically export CSVs into `data/output/`.
Generic ingestion runs in bounded chunks and persists rows, ingestion history,
quality results, errors, and quarantine entries in the configured database.
The Data import page also offers a sample workflow selector for the ETL, ELT,
quality, incremental, CSV Replay, and optional Kafka demos.

Chunked source-read smoke check:

```powershell
python -B -c "from pipelines.batch.extract import extract; print([len(c) for c in extract({'source':'data/raw/orders.csv'}, batch_size=10)])"
```

## CSV Replay and streaming

For dashboard replay, upload `raw/cybersecurity_attacks.csv` (or another
compatible CSV) through **Data import**, then open **Streaming → CSV Replay**.
Select the imported dataset and use **stream_cyber** to start or replay it.
The selector lists only ready CSVs with source IP, destination IP, attack type,
severity, and an anomaly or risk score. The generic `raw/cyber_events.csv`
does not include an anomaly/risk score, so it is not eligible for CSV Replay.
If there is no compatible imported CSV, Start/Replay remain disabled; the
dashboard does not fall back to a configured default CSV.

The engine writes event state and checkpoint offsets to its configured
database. For checkpoint continuity, keep the same imported source and
database. Use the dashboard's Streaming view to pause/unpause a continuous run
or stop it. The JSONL event file is intended for the modular normalizer/Kafka
producer, not the existing CSV Replay pipeline. For Kafka consumer setup and
sample message publishing, see [`docs/KAFKA_SETUP.md`](../docs/KAFKA_SETUP.md).

## Kafka

Kafka remains optional. Install the optional client and start the existing
Compose service only when Docker is available:

```powershell
python -m pip install -r requirements-kafka.txt
docker compose --profile kafka up -d --wait kafka
$env:MINIFLOW_KAFKA_BROKERS = 'localhost:19092'
python -B tools\publish_sample_events.py --limit 10
```

The producer uses `MINIFLOW_KAFKA_TOPIC` when set (otherwise
`miniflow.events`) and reports delivery failures. Configure the MiniFlow
consumer with the same broker/topic and `MINIFLOW_KAFKA_ENABLED=1`. A successful
producer `--help` or script invocation without a broker does **not** prove
Kafka integration; verify against a running broker before claiming that it
works.

## Quality scenarios

Each file in `raw/quality_scenarios/` is separate from the clean inputs:

- `customers_missing_email.csv`: required-value omission.
- `customers_invalid_email.csv`: malformed email value.
- `customers_invalid_date.csv`: malformed registration date.
- `customers_duplicate.csv`: two identical customer rows.
- `orders_invalid_quantity.csv`: non-numeric quantity.
- `orders_negative_quantity.csv`: negative quantity.
- `orders_invalid_date.csv`: malformed order date.
- `orders_unknown_customer.csv`: customer ID absent from the clean customer set.
- `products_schema_inconsistent.json`: extra `unexpected_attribute` field.

`raw/incremental_events.csv` is a clean, time-ordered input, not a quality
failure scenario. `streaming/streaming_events_invalid.jsonl` has a non-date
timestamp and numeric severity to exercise an explicitly configured stream
quality contract.

The shared quality validator supports required fields, exact schema fields,
types, allowed values, email/date/timestamp/severity formats, and numeric or
length constraints. Sample ETL/quality workflows also validate duplicate
business keys and customer/product references. Invalid rows are persisted in
`record_errors` and `quarantine`; measured accepted/processed counts are
persisted as a `data_quality` result. The sample quality workflow currently
processes 88 fixture rows, accepts 78, rejects 10, and calculates 88.64%.
These values are computed from the current input files, not configured as a
constant.

## Incremental demo

Select **incremental_events** and **Incremental ingestion** in the Data import
sample workflow section. Its `record_id` identity and `updated_at` field are
preconfigured. The engine reads the stored watermark, filters rows by the
normalized `(updated_at, record_id)` marker, and writes the new watermark only
after a successful persistence transaction. A rerun with no changes processes
zero rows. If testing interactively, do not change the existing source file;
use a copy when experimenting with changed records.

The generic dataset editor also exposes an optional incremental field selector.
Select identity columns before processing; the field must contain ISO dates or
timestamps. A run with rejected rows or an execution error does not advance the
watermark.

The invalid streaming JSONL event fails when the consumer is configured with a
quality contract such as:

```powershell
$env:MINIFLOW_KAFKA_EVENT_QUALITY = '{"required":["event_id","timestamp","source","event_type","severity"],"types":{"event_id":"str","timestamp":"timestamp","source":"str","event_type":"str","severity":"str"}}'
```

Kafka still requires a real broker and configured consumer to exercise DLQ
behavior; the fixture alone does not demonstrate broker integration.
