# Troubleshooting

- If PostgreSQL integration is skipped, set `MINIFLOW_TEST_POSTGRES_URL` to a disposable `miniflow_test_*` database.
- If a CSV replay source is unavailable, set `DATASET_PATH` or `PROJECT_DIR`.
- If authentication is enabled, use a bearer token or `miniflow_session` cookie returned by login.
- If a schema upgrade reports a newer database, do not downgrade records; stop and restore a compatible backup.
- If a test leaves a task running, stop the test process and rerun the isolated harness; no application database is deleted.
