# MiniFlow data engineering integration report

## Outcome

The sample data path now connects the shared validator, generic ingestion,
incremental watermark handling, Engine-based ETL/ELT/quality workflows, sample
catalog APIs, and Data import UI. Outputs, quality summaries, lineage,
execution history, and quarantine records are persisted using the existing
MiniFlow database/catalog.

No sample datasets were regenerated or replaced in this follow-up. Changes
were confined to data validation/incremental/workflow integration, API/UI
access to those results, focused tests, and directly related documentation.

The finalization follow-up also corrected historical DAG detail lookup to use
the run's immutable workflow-version snapshot, fixed Kafka client discovery,
added durable Kafka event persistence with commit-safe replay behavior, and
made the compatible `data/raw/cybersecurity_attacks.csv` fixture discoverable
through `PROJECT_DIR`.

## Implemented behavior

- Reusable required/type/allowed/format/constraint/schema validation; sample
  workflows also validate business-key uniqueness and customer/product
  references.
- Explicit rejected-row reasons and original payloads in quarantine and
  record-error storage; quality scores are calculated from accepted and
  processed counts.
- Incremental source filtering uses persisted normalized timestamp plus
  identity markers; successful persistence and watermark movement share a
  transaction. Failure/rejection does not advance the watermark.
- Sample customer/order ETL, product/order SQL ELT, and data quality/quarantine
  execute as Engine workflows and write catalogued datasets and lineage.
- Sample data catalog, import, and run APIs; UI controls for sample selection,
  workflow selection, run history, schemas, output previews, quality, and
  quarantine reasons.
- URL-encoded dataset IDs resolve for output dataset preview and records.
- Kafka consumer code persists accepted event payloads with partition/offset
  uniqueness, stores rejected payloads idempotently in the DLQ, commits only
  after persistence, and advances the consumer offset only after broker commit.
  Persisted counters share a transaction with the event/DLQ row.
  `/api/kafka/events` and the Kafka management page expose actual persisted
  records.
- Workflow history uses persisted per-run DAG definitions. Missing historical
  version snapshots are surfaced instead of being replaced by the current DAG.

## Verification

| Check | Result |
|---|---|
| `python -B tools\run_tests.py -k test_generic_ingestion` | 15 passed |
| `python -B tools\run_tests.py -k test_sample_catalog_import_and_engine_demo_api` | 1 passed; API confirms incremental launch processes 20 rows initially and 0 on unchanged rerun |
| `python -B tools\run_tests.py` | 78 tests run in 190.013s; 77 passed, 1 PostgreSQL test skipped |
| Browser UI on isolated SQLite | Customers + Orders ETL run #2 succeeded: 78 examined, 50 accepted, 0 rejected, 50 output rows. Browser DAG displayed 4 nodes and 3 dependency edges on a versioned resilience run; keyboard task selection and empty Kafka states worked; stable reload error list was empty. |
| PostgreSQL integration | Skipped: no isolated `miniflow_test_*` database |
| Kafka broker integration | Not tested: Docker daemon unavailable and optional Python client unavailable |

Full test output and detailed scenario evidence are in
[SAMPLE_DATA_VALIDATION_REPORT.md](./SAMPLE_DATA_VALIDATION_REPORT.md).
User-facing instructions are in [DEMO_GUIDE.md](./DEMO_GUIDE.md),
[BATCH_PROCESSING.md](./BATCH_PROCESSING.md), and
[DATA_QUALITY.md](./DATA_QUALITY.md).

## Remaining issues and readiness

- Kafka producer/consumer delivery, reconnects, manual offset commits, and
  graceful broker shutdown still require a real broker integration run. Local
  mocked tests cover event/DLQ persistence ordering and idempotent retry.
- PostgreSQL migration/runtime compatibility requires a disposable PostgreSQL
  integration database.
- This validation is not a production-readiness certification. External
  infrastructure checks remain incomplete; broader tenant/workspace
  authorization and deployment hardening should be evaluated separately.
