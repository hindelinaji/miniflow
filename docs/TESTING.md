# Testing

Run:

    python -B tools\run_tests.py

The isolated runner uses temporary application, warehouse, assets, upload, and log paths. PostgreSQL tests require `MINIFLOW_TEST_POSTGRES_URL` naming a disposable database matching `miniflow_test_*`.

The suite covers DAG validation, parallelism, trigger rules, retry/timeout/cancellation, recovery, contract behavior, migration, CSV/JSON/REST ingestion, ETL/ELT, backfill, stream checkpoints, and HTTP smoke behavior.
