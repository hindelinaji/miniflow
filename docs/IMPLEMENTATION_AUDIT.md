# MiniFlow Implementation Audit

## Baseline

- Repository root: `C:\Users\hp\Downloads\miniflow`
- An additional nested copy exists at `C:\Users\hp\Downloads\miniflow\miniflow\miniflow`; it was not used or modified.
- Python compilation completed without syntax errors.
- Baseline isolated suite: 55 tests run, 47 passed, 7 failed, 1 PostgreSQL test skipped, before implementation changes.

## Repository Findings

### Implemented and working

- Custom DAG engine with dependency scheduling, trigger rules, parallel execution, retry, timeout, stop, queue limits, and SQLite/PostgreSQL database access.
- CSV replay streaming with named generations, checkpoint progress, pause/unpause, replay confirmation, interruption recovery, and finite-stream resume.
- Generic CSV, JSON, JSON Lines, REST, upload, and registered database-table ingestion.
- Canonical payload deduplication and optional identity-column upserts.
- ETL/ELT staging concepts, backfill tasks, rejected-record storage, and lineage writes from real pipeline operations.
- Loopback HTTP service, origin/forwarding checks, rotating logs, run history, metrics, CSV exports, and a plain HTML/JavaScript dashboard.
- PostgreSQL migration tool with parity and checksum verification.

### Critical gaps found

- `Engine.contracts()` generated fake, task-specific contracts when the registry was empty. Missing contracts were therefore displayed as registered implementations.
- `set_schedule()` explicitly rejected catchup and the scheduler stored no timezone-aware next-run state.
- `_register()` repeatedly stored the hardcoded workflow version `"2.0"` and runs did not record an exact immutable workflow version.
- Resource pools existed only as in-memory semaphores; pool state, capacity changes, allocation history, workers, heartbeats, and worker recovery were not persisted.
- Authentication was only loopback validation. There were no server-side users, passwords, sessions, roles, workspaces, or workspace-scoped authorization.
- Data contracts, profiling, drift, quarantine, and incremental-watermark functionality were not backed by a complete platform schema.
- Kafka was optional in documentation only; Docker Compose and runtime connectors did not provide producer/consumer/DLQ behavior.
- Several existing upgrade tests timed out with tasks left in `running` or `queued`; the baseline needs targeted engine/process debugging after implementation foundations are stable.

### Baseline failures

- ELT/ETL tasks remained running or queued past the test deadline.
- Playbook tasks remained running or queued past the test deadline.
- Streaming micro-batch run remained running past the test deadline.
- Alert dispatch/quality playbook remained running past the test deadline.
- PostgreSQL integration was skipped because `MINIFLOW_TEST_POSTGRES_URL` was not configured.

## Lifecycle Trace

- Workflow: creation/configuration -> validation -> pipeline registry -> schedule/manual trigger -> task graph -> persisted run/task state -> retry/timeout/stop/recovery -> history/export.
- Data: source adapter -> bounded read -> staged record processing -> bronze/raw or warehouse persistence -> silver validation -> gold SQL aggregation -> quality/lineage/quarantine.
- SOC: CSV/ingestion event -> normalization -> detection/rules -> reputation enrichment -> alert/risk evaluation -> playbook -> task responses -> audit.

## Immediate implementation order

1. Correct schema version 3 and platform tables.
2. Replace fake contracts and add real registration/validation APIs.
3. Implement timezone/catchup scheduler behavior and persistent schedule fields.
4. Implement immutable workflow versions and persisted run version associations.
5. Implement resource pool and worker persistence APIs.
6. Implement authentication/RBAC/workspace foundations and protect privileged APIs.
7. Add profiling, drift, quarantine, Kafka configuration/DLQ, frontend integration, and documentation.
