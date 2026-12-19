# Batch and Streaming Test Report

Command:

    python -B tools\run_tests.py

Result:

- 59 tests discovered
- 58 passed
- 1 PostgreSQL integration test skipped
- SQLite, Batch, CSV Replay, ETL/ELT, DAG, recovery, API, and migration tests passed

Focused modular test command:

    python -B tools\run_tests.py -k test_batch_streaming

Result: 4 passed.

Docker verification:

    docker compose --profile kafka config

Result: Kafka and PostgreSQL profiles parse successfully. No Kafka broker integration test was run.
