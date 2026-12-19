# Sample data and integration validation

## Scope and summary

The checked-in synthetic data environment was not regenerated during this
follow-up. Sample validation, incremental ingestion, real Engine workflows,
catalog/API integration, and the sample-data UI were exercised without
replacing the existing data files.

## Dataset inventory

| Dataset | Fixture rows | Bytes | Purpose |
|---|---:|---:|---|
| `data/raw/customers.csv` | 20 | 1,972 | Customer source and ETL join |
| `data/raw/orders.csv` | 50 | 3,027 | Order source, ETL/ELT joins, foreign keys |
| `data/raw/products.json` | 8 | 1,296 | JSON source and ELT staging |
| `data/raw/cyber_events.csv` | 100 | 8,933 | Generic cyber event schema |
| `data/raw/cybersecurity_attacks.csv` | 100 | 7,985 | Existing ETL/ELT/CSV Replay-compatible schema |
| `data/raw/incremental_events.csv` | 20 | 1,214 | Stable `record_id` + `updated_at` watermark demo |
| `data/streaming/streaming_events.jsonl` | 100 | 20,109 | Synthetic event-by-event/Kafka producer input |
| `data/streaming/streaming_events_invalid.jsonl` | 1 | 161 | Invalid event contract example |
| `data/raw/quality_scenarios/customers_missing_email.csv` | 1 | 151 | Required field omission |
| `data/raw/quality_scenarios/customers_invalid_email.csv` | 1 | 163 | Invalid email |
| `data/raw/quality_scenarios/customers_invalid_date.csv` | 1 | 180 | Invalid date |
| `data/raw/quality_scenarios/customers_duplicate.csv` | 2 | 268 | Duplicate customer key |
| `data/raw/quality_scenarios/orders_invalid_quantity.csv` | 1 | 157 | Invalid integer type |
| `data/raw/quality_scenarios/orders_negative_quantity.csv` | 1 | 147 | Quantity constraint violation |
| `data/raw/quality_scenarios/orders_invalid_date.csv` | 1 | 146 | Invalid date |
| `data/raw/quality_scenarios/orders_unknown_customer.csv` | 1 | 154 | Unknown customer reference |
| `data/raw/quality_scenarios/products_schema_inconsistent.json` | 1 | 213 | Unexpected field |

Generated files remain synthetic and deterministic. Generation commands and
the no-overwrite option are documented in [data/README.md](../data/README.md).

## Validation evidence

| Feature | Exact test/command | Actual result | Status |
|---|---|---|---|
| Generator determinism, configurable counts, and overwrite protection | `python -B tools\run_tests.py -k test_sample_data` | Generator tests compare byte-identical results for the same seed, verify requested row counts/references, refuse overwrites by default, and preserve unrelated files under `--force`. Included in the full suite. | PASS |
| Chunked CSV and JSON reader compatibility | `python -B tools\run_tests.py -k test_sample_data` | Five orders read as chunks `[2, 2, 1]`; JSON products and the compatibility CSV parse with existing readers. | PASS |
| Shared quality rules and persisted quarantine | `python -B tools\run_tests.py -k test_generic_ingestion` | 15 tests passed. Domain case accepted 1/2 records, quarantined the invalid record with explicit email/date/severity/quantity/total reasons, and persisted a calculated 50.0% score. | PASS |
| Sample ETL/ELT through Engine | `python -B tools\run_tests.py -k test_engine_sample_workflows` | Engine test verifies customer/order ETL output 50 rows, products/order SQL ELT output 50 rows, and persisted outputs. | PASS |
| Quality workflow and lineage | Same Engine test | 88 records: 78 accepted, 10 quarantined; persisted score 88.64%; three lineage records. | PASS |
| Incremental initial, changed, duplicate, and failed runs | `python -B tools\run_tests.py -k test_generic_ingestion` and Engine test | 20-row initial sample load, 0-row unchanged rerun, changed identity updates through idempotent upsert, and failure leaves the old watermark unchanged while persisting quarantine. | PASS |
| CSV Replay | `python -B tools\run_tests.py -k test_engine_sample_workflows` | Actual Engine Replay processed four rows in the Engine sample test. Existing pipeline test also processed three events and persisted them. | PASS |
| Sample catalog/import/launch/output API | `python -B tools\run_tests.py -k test_sample_catalog_import_and_engine_demo_api` | API test passed: catalog reports 20 customers, import returns 20 preview rows, JSONL generic import is rejected with HTTP 400, ETL run succeeds, output has 50 rows, its API preview has 20 records, three lineage edges persist, and incremental API launches process 20 rows initially and 0 on an unchanged rerun. | PASS |
| Frontend sample experience | Browser at `http://127.0.0.1:18921` using isolated temporary SQLite; steps: **Data import → customers → Add selected input to catalog → Customers + Orders ETL → Launch workflow**; then launch **Data quality + quarantine** and open **Data quality** and **Quarantine** | 16 sample options loaded; customers registered with 20 preview records; ETL launched as run #1 and completed successfully with a 50-row output shown in the output table; quality workflow displayed 88.64%; Quarantine showed 10 rejected records with reasons/original payloads. Captured browser `pageerror` and console-error list was `[]`. | PASS |
| Final sample ETL and DAG browser checks | Isolated app at `http://127.0.0.1:18090`; `POST /api/sample-data/run` with `{"mode":"customers_orders_etl"}`; `POST /api/batch/start` with `{"pipeline":"resilience_demo"}` | Sample ETL run #2 returned success: 78 examined, 50 accepted, 0 rejected, 50 output rows, quality score 100. The version-1 DAG rendered the persisted dependency graph; the resilience run showed 4 nodes/3 edges, a successful retry, and task-level logs/output. The raw sample path fallback was verified: `process_day` succeeded against the `data/raw` fixture. The demo run overall ended failed because its intentionally 5-second `slow_task` timed out. Keyboard task selection worked; a stable reload produced no browser console/page errors. | PARTIAL |
| Project-relative sample path compatibility | `python -B tools\run_tests.py -k test_dataset_path_resolves_from_project_dir` | Confirms configured `DATASET_PATH` still takes precedence and `PROJECT_DIR\data\raw\cybersecurity_attacks.csv` is found when the legacy `data\` location is absent. | PASS |
| Kafka unit-level persistence and commit ordering | `python -B tools\run_tests.py -k test_kafka_`; `python -B tools\run_tests.py -k invalid_kafka_event_is_quarantined` | Five Kafka-prefixed tests passed; the separate invalid-event test passed. Valid-event persistence precedes manual commit; redelivery is idempotent; broker progress advances only after successful commit; invalid events persist once in the DLQ before commit. These are isolated DB/mocked-consumer tests, not broker tests. | PASS |
| Kafka API and management page | `python -B tools\run_tests.py -k kafka_events_endpoint_returns_persisted_payload_and_bounds_limit`; isolated browser at `http://127.0.0.1:18090` | API returns event payload and rejects limits above 200. Browser shows Kafka disabled, client unavailable, and explicit empty states for events/DLQ; captured reload console/page errors were `[]`. | PASS |
| Kafka broker and delivery | `docker info --format '{{json .ServerVersion}}'`; `python -c "import importlib.util; print(importlib.util.find_spec('confluent_kafka'))"` | Docker daemon was unreachable at `npipe:////./pipe/dockerDesktopLinuxEngine`; `confluent_kafka` resolved to `None`. No real producer/consumer delivery, reconnect, shutdown, or broker DLQ behavior is claimed. | NOT TESTED |
| PostgreSQL migration/integration | `python -B tools\run_tests.py` | One PostgreSQL integration test skipped: `Requires an isolated PostgreSQL database named miniflow_test_*`. SQLite integration passed. | NOT TESTED |
| Full regression suite | `python -B tools\run_tests.py` | `Ran 78 tests in 190.013s`; `OK (skipped=1)`: 77 passed, one PostgreSQL integration test skipped because no disposable database was configured. | PASS |

## Limitations

- Kafka needs the optional `confluent-kafka` package and reachable broker.
  `docker compose --profile kafka up -d --wait kafka` and producer/consumer
  validation were not performed successfully in this environment.
- PostgreSQL-specific migration and runtime behavior remains unverified
  without a disposable `MINIFLOW_TEST_POSTGRES_URL` named `miniflow_test_*`.
- Kafka unit tests exercise persistence/commit ordering with a mocked consumer;
  no broker was available for end-to-end publish/consume or reconnect checks.
- The browser run exercised data selection/import, ETL launch, output
  inspection, quality, and quarantine on an isolated local database. It did
  not exercise Kafka publishing or PostgreSQL.
- The browser demo used temporary data; no generated sample files or normal
  user database were modified by that check.
- A follow-up isolated browser run through `/api/sample-data/run` completed the
  Customers + Orders ETL as run #2: 78 examined, 50 accepted, 0 rejected, and
  50 output rows. The DAG detail view showed the persisted workflow version,
  task output, and logs; keyboard selection worked.
- Workflow output files are persisted in MiniFlow's dataset/event tables;
  they are not automatically exported into `data/output/`.
