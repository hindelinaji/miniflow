# Batch and Streaming Architecture Audit

## Baseline

- Repository: `C:\Users\hp\Downloads\miniflow`
- Baseline command: `python -B tools\run_tests.py`
- Result: 55 tests discovered, 54 passed, 1 PostgreSQL integration skipped.
- PostgreSQL integration requires `MINIFLOW_TEST_POSTGRES_URL` for a disposable `miniflow_test_*` database.

## Existing Architecture

### Batch

- `pipelines.py` contains ETL and ELT task functions plus backfill and reprocessing pipelines.
- ETL writes a run-scoped raw CSV, transforms it in bounded CSV batches, validates a data contract, and loads the warehouse.
- ELT stages raw valid rows, loads them to the SQL destination, then rebuilds the clean SQL table.
- `generic_data.py` ingests upload, CSV, JSON, JSON Lines, REST, and registered database sources in configurable chunks.
- Execution is coordinated by `Engine._execute_dag()` and persisted in `runs`, `task_runs`, `task_attempts`, `logs`, `xcom`, and `record_errors`.
- Scheduling, retries, timeout, pool limits, and worker APIs are in `engine.py`.

### Streaming

- `streaming.py` implements bounded CSV replay event processing.
- `stream_progress.py` persists generations and offsets.
- Replay supports pause, resume, replay confirmation, finite continuation, and interruption recovery.
- The task remains attached to the central workflow engine and runs in a task process.
- Malformed rows are persisted as execution errors.

### Kafka

- `kafka.py` only reads environment configuration and detects whether a Python client is installed.
- Redpanda-compatible Kafka is available as an optional Docker Compose profile.
- No real Kafka consumer or producer loop was implemented, and no runtime Kafka integration test was run.

### Gaps

- No dedicated Batch or Streaming package responsibilities.
- Kafka is configuration-only.
- Streaming metrics are stored partly through stream progress but lack a dedicated Kafka/DLQ event processor model.
- Frontend Kafka management is status-only.
- Batch APIs expose dataset/rejection/history endpoints but no dedicated batch job registry.
- `core/` contains only a compatibility engine import.
- `pipelines/` is an empty package directory.

## Compatibility Decision

Existing modules will remain import-compatible. New packages will re-export or delegate to existing implementations:

- `pipelines/batch/` wraps the existing ETL/ELT and generic ingestion execution.
- `pipelines/streaming/` wraps CSV replay and streaming state.
- `core/scheduler.py`, `core/worker.py`, and `core/execution_context.py` expose focused compatibility components.

No files are moved or deleted.
