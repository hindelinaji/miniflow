# Batch processing

MiniFlow batch work runs through the existing `Engine` and task DAGs. It
supports retries, timeouts, resource pools, immutable workflow versions,
persisted logs/run history, and persisted task metrics.

## Entry points and data flow

- `pipelines/batch/extract.py`: bounded chunk reads from CSV.
- `pipelines/batch/transform.py`: reusable chunk transforms.
- `pipelines/batch/load.py`: bounded load hook.
- `pipelines/batch/incremental.py`: normalized persisted watermark and
  `(timestamp, identity)` tracking.
- `generic_data.py`: generic CSV/JSON, uploaded, REST JSON, database, sample,
  and workflow-output ingestion.
- `sample_demos.py`: sample ETL, SQL ELT, and data-quality workflows.

Generic ingestion reads in configurable chunks and persists accepted events,
run counts, rejected rows, quality results, and errors. The `continue` policy
stores valid rows and quarantines invalid rows; the default `fail` policy
records the rejection and fails the run.

## ETL, ELT, and sample runs

- ETL transforms/joins customer and order inputs in Python and loads a
  catalogued workflow output dataset. The sample produces 50 joined orders.
- ELT stages raw products/orders in `sample_demo_stage`, then performs the
  join in SQL and persists the 50-row output. Staging is scoped by run ID and
  cleaned/replaced for a rerun.
- Generic CSV/JSON ingestion can be launched from **Data import** or
  `/api/datasets/{id}/ingest`.

Select **Data import → Sample workflows** to launch ETL, ELT, quality,
incremental, CSV Replay, or Kafka publishing. The exact example requests and
result paths are in [DEMO_GUIDE.md](./DEMO_GUIDE.md).

## Incremental behavior

When `incremental_field` is provided, the field must exist in the source
schema and configured identity keys must exist. MiniFlow reads the persisted
watermark before source iteration and selects rows beyond the normalized UTC
`(field, identity)` marker. The database upsert is idempotent by identity.
Watermark persistence is in the successful ingestion finalization transaction;
errors or rejects leave the previous watermark intact. Incremental retry of a
failed-row subset is rejected explicitly to avoid skipping rows.

For the bundled demo, select `incremental_events` with `updated_at`. The first
run processes 20 rows, an unchanged rerun processes zero, and tests verify a
changed record is applied, duplicate retries are idempotent, and a failed run
does not move the watermark.

## Verification commands

```powershell
python -B tools\run_tests.py -k test_generic_ingestion
python -B tools\run_tests.py -k test_engine_sample_workflows
python -B tools\run_tests.py -k test_sample_catalog_import_and_engine_demo_api
python -B tools\run_tests.py
```

Current results: 15 generic-ingestion tests passed; sample Engine and
catalog/API tests passed; the final complete suite ran 78 tests, with 77
passing and the PostgreSQL-only integration test skipped because no disposable
`miniflow_test_*` PostgreSQL database was configured. Kafka's mocked persistence
tests pass, but broker integration was unavailable. The compatible legacy
cyber fixture is discovered under `PROJECT_DIR\data\raw` when not overridden
by `DATASET_PATH`. See
[SAMPLE_DATA_VALIDATION_REPORT.md](./SAMPLE_DATA_VALIDATION_REPORT.md) for
evidence and remaining limitations.
