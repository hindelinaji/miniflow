# MiniFlow / SOC DataOps Platform

MiniFlow is a local Python data workflow orchestrator with a browser dashboard, SQLite storage, and an optional PostgreSQL backend. It runs batch, streaming, data import, quality, backfill, reprocessing, and simulated SOC workflows through one pipeline engine. PostgreSQL runtime compatibility is exercised only when a disposable test instance is available.

## Run locally

Use Python 3.11 or later and install the requirements in a virtual environment. The current validation environment uses Python 3.13.17.

    python -m venv .venv
    .\.venv\Scripts\python.exe -m pip install -r requirements.txt

In PowerShell, explicitly select SQLite when a local .env already selects PostgreSQL. Use an absolute path for the SQLite database.

    $dbPath = (Join-Path (Get-Location) 'miniflow.db').Replace('\', '/')
    $env:DATABASE_URL = "sqlite:///$dbPath"
    .\.venv\Scripts\python.exe run.py

Open **http://127.0.0.1:8090** and keep the terminal open. Stop with Ctrl+C. The server stops intake, signals active tasks, and gives workers a bounded period to finish. A subsequent startup marks interrupted runs and attempts terminal. Start a second installation with its own database. A main-database ownership lock prevents two application instances or a migration and application from operating on the same database simultaneously.

Optional setup for the SOC and legacy data workflows:

    $env:PROJECT_DIR = 'C:\path\to\workspace'
    $env:DATASET_PATH = 'C:\path\to\cybersecurity_attacks.csv'
    .\.venv\Scripts\python.exe run.py seed

The cyber CSV requires Timestamp, Source IP Address, Destination IP Address, Protocol, Attack Type, Severity Level, and Anomaly Scores. It can also be discovered under PROJECT_DIR or its data folder. With no PROJECT_DIR, lookup additionally checks the app and the legacy Downloads fixture location. Seed creates local example assets and the blacklist if it is missing. Data import works without the cyber CSV.

### PostgreSQL using Docker Compose

1. Create a local .env from .env.example if one does not already exist. Set the Compose administrator and application passwords separately and ensure DATABASE_URL uses the application role and published port. Remove any earlier shell override for DATABASE_URL if you intend to use .env.
2. Run the checks below. PostgreSQL publishes port 55432 on loopback by default. Compose creates a named data volume, initializes the application role on the first start, and waits for pg_isready.
3. Run the application on the host with run.py. Visit /api/health to check the running application and database. Use Ctrl+C before stopping PostgreSQL. docker compose stop postgres retains the data volume.

    docker compose up -d --wait postgres
    docker compose ps
    .\.venv\Scripts\python.exe run.py

### Migrate an existing SQLite installation

Stop the application and take backups. Use a disposable PostgreSQL destination for a rehearsal. Once verified, use an empty destination for the actual cutover. Supply the exact sources instead of relying on discovery.

    python tools\migrate_sqlite_to_postgres.py --source .\miniflow.db --source .\assets.db --source 'C:\path\to\warehouse_miniflow.db'

The migrator opens SQLite sources read-only, checks for ambiguous source tables, applies typed JSONB and UTC timestamp conversion, verifies full-table counts and SHA-256 checksums inside one PostgreSQL data transaction, and restarts identity sequences in that transaction. Timestamp keys are ordered in UTC for parity, and a conversion that makes two source primary keys identical aborts the migration. A failed parity check rolls back the row changes. Destination schema preparation is a separate transaction. Source timestamps without a zone are interpreted as UTC. Empty SQLite fallback files or external warehouse overrides may be omitted if they are outside the migration scope.

Startup uses `schema_migrations` to apply each numbered upgrade once, in a transaction on either backend. Schema version 2 introduces namespaced progress, checkpoint archives, recovery metadata, and per-run silence reports. It keeps the original checkpoint and event tables. The built-in stream inherits the old `main` checkpoint when its ownership is unambiguous. If historical events or rejection records show that a custom stream also used `main`, both streams require an explicit replay. Their original checkpoint remains available for inspection.

Copy any retained upload files separately and keep the saved paths usable. Back up database files and uploads together. For PostgreSQL backups, use pg_dump with the intended DSN. Restore into a clean destination with psql. Database and upload retention is operator-managed. Database startup never purges user records. Application file logs rotate at 2 MiB with five backups.

## Dashboard workflows

| View | Use |
|---|---|
| Dashboard | View persisted pipeline execution totals, success/failure/running/pending counts, completed-run success rate, task status counts, recent task executions, and status charts. |
| Pipelines and Batch processing | Inspect DAG dependencies, configure a named pipeline from a built-in template, run it with JSON parameters, stop it, and manage its schedule. Template defaults and overrides for task retries, timeouts, and priorities persist in the database. DAG definitions live in pipelines.py. |
| Streaming | Run CSV Replay with the `stream_cyber` pipeline. The dashboard lists only ready, compatible imported/sample CSV datasets; it requires source IP, destination IP, attack type, severity, and an anomaly or risk score. Select a dataset to start or continue from its checkpoint, or confirm a replay from the beginning. If no compatible dataset is available, the list is empty and Start/Replay are disabled. The dashboard does not offer an implicit configured-default CSV. |
| ETL and ELT | ETL extracts and transforms in Python, validates, and upserts the warehouse. ELT extracts, upserts raw rows, and rebuilds the clean SQL table. Files are scoped by database and run. The Lineage view shows recorded edges. |
| Data import | Upload CSV/JSON, connect a public REST JSON source, or register a known database table. Map fields, choose identity columns before the first ingest, and configure rules. **Run a workflow on this dataset** opens the pipeline picker with the selected dataset. Generic ingestion accepts every catalog source. ETL, ELT, CSV quality checks, and stream replay accept compatible uploaded or sample CSV files. |
| Data quality | Run legacy null and duplicate checks or pass field-level checks with quality. Generic ingestion, ETL, and ELT can stop on invalid input or quarantine it and continue. |
| Backfill and reprocessing | Run incremental, date-range and selective backfill, or recompute selected warehouse days. Dataset history can reprocess captured rejected records with the current mapping and quality policy. |
| Alerts and Playbooks | Replay CSV alerts with the live feed or simulate an alert; its matching playbook is selected automatically. Alert, overview, and ticket views display severity and risk, with a baseline risk estimate when source data omits it ([details](docs/SOC_SOAR.md)). Stop cancels the active run and pauses automatic dispatch for that playbook until resumed; manual runs remain available. Firewall/blocking, isolation, reputation, and notification actions are simulations. |
| Execution history | Filter and inspect runs, dependencies, task statuses, timings, record counts and attempts. Rerun a batch or playbook, continue a stream, or resume an eligible interrupted stream. Technical logs and task output are available through the API. |
| Overview and Admin / Operations | Monitoring is grouped under Overview. Audit, task activity, registry, resource pools, workers, user accounts, and workspaces are under Admin / Operations. `/api/metrics` returns JSON and `/metrics` provides Prometheus exposition. |
| Kafka (under Streaming) | The optional consumer listens to the configured topic; starting it does not produce messages. Publish sample events from the Kafka screen or use another producer. The screen shows connection state, accepted/rejected counts, recent activity, and events. See [Kafka setup](docs/KAFKA_SETUP.md). |

### Using CSV Replay

1. In **Data import**, upload a CSV and wait until its status is **ready**.
2. Open **Streaming → CSV Replay** and select that dataset. Only compatible CSVs appear; files such as `creditcard.csv` without the required alert fields are excluded.
3. Use **Start stream** to continue from the saved checkpoint, or **Replay from beginning** to archive the existing checkpoint and start at offset zero.

The required CSV fields are source IP, destination IP, attack type, severity, and at least one anomaly-score or risk-score field. If no compatible imported dataset exists, the selector reports that none are available and disables Start/Replay until one is imported. Checkpoints are tied to the selected source; use Replay from beginning when intentionally switching sources.

### Ingestion identity and quality

Without configured identity columns, the engine deduplicates identical payloads using a canonical content hash. With identity columns, repeated records update the matching stored event, even if a REST source returns them in a different order. Each rule action is recorded once per stored event and rule. A shorter source does not delete earlier events. An ingest can be partially successful. Its history distinguishes attempted, committed, and rejected records. A parsing failure can leave earlier committed batches visible. Reprocessing captured rejects uses their saved payloads, while a full rerun reads the live source again.

The four optional mapped fields are timestamp, source, category, and score. Scores must be finite numbers. Rules support a score threshold or exact category equality and can create a ticket, audit entry, or engine event. The quality object accepts required (field names), types (field-to-type map), and allowed (field-to-allowed-values map). Type names are str, integer, number, boolean, timestamp, and object. CSV values enter the generic reader as strings. Mapped scores are converted numerically during ingestion.

### ETL and ELT record validation

Both pipelines default to fail-fast. The failing source record and its error are stored before the run stops, and the destination load does not begin. To quarantine invalid records and load the valid ones, enter the following under **Run parameters** when starting either pipeline. You can also save the parameters as template defaults.

```json
{"error_policy":"continue","quality":{"required":["protocol"],"allowed":{"severity":["High","Medium","Low"]}}}
```

Batch quality rules use normalized field names such as ts, src_ip, dst_ip, protocol, attack_type, severity, anomaly, hour, and is_high_severity. Timestamps with offsets are normalized to UTC. Execution history shows per-task record counts and rejection reasons. Rejection rows use one-based record numbers after the header, excluding blank lines. The Quality view reports rejected records as warnings for continue mode and failures for fail-fast mode.

ETL continues to skip duplicate identities and rows with an empty anomaly unless a quality rule requires the anomaly. ELT preserves absent anomaly values as NULL. Source-level errors such as missing headers or broken CSV quoting stop extraction in either mode.

### Scheduling and recovery

Manual, interval, and five-field UTC cron triggers use the same engine. If cron is configured, it takes precedence over the interval. Both honor enabled and paused. Slot claims are persisted and active-run limits prevent concurrent duplicates. A missed interval may run once at the next available poll. Cron occurrences missed during downtime or while busy are skipped. There is no catchup or per-schedule timezone. Run statuses are queued, running, paused (continuous streams), stopping, success, failed, and stopped. Retry state lives on each task. Terminal batch and playbook runs can be rerun from the beginning. Failed-task-only recovery is unavailable.

Stream transaction boundaries cover event persistence, routing, and checkpoint advancement together. Stream offsets are tied to the replay source. Start a new named stream or confirm a replay from the beginning to use a changed CSV. A replay archives the prior generation and starts at offset zero. Past events, alerts, and runs remain in storage. Stream playback uses a local CSV.

| Operation | API and behavior |
|---|---|
| Full rerun | `POST /api/runs/rerun` with `run_id` starts a new batch or playbook execution from the first task and returns `full_rerun`. |
| Stream continuation | `POST /api/streams/start` or a stream run sent to `POST /api/runs/rerun` queues a new execution at the current committed offset and returns `stream_continuation`. A finite continuation uses its requested batch limit. |
| Interrupted stream resume | `POST /api/runs/resume` with `run_id` accepts the latest interrupted stream when its checkpoint is still valid. It returns `resume_from_checkpoint`. A finite run processes only its remaining record count. Batch and playbook work uses a full rerun. |
| Replay from beginning | `POST /api/streams/replay` with `pipeline`, optional `params`, and `confirm: true` archives existing progress and queues from offset zero. It returns `replay_from_beginning`. Stop an active run before requesting replay. |
| Pause or unpause | `POST /api/streams/pause` and `POST /api/streams/resume` change the existing continuous run without creating a new run. Their modes are `pause` and `unpause`. |

Stream health distinguishes idle, starting, healthy, paused, stopped, completed, unhealthy, and checkpoints that require a confirmed replay. A running stream becomes unhealthy after no checkpoint advancement for the greater of 15 seconds and three configured intervals. Start and unpause grant a fresh grace period. Silence reports are deduplicated per run and heartbeat.

## Configuration

| Setting | Purpose |
|---|---|
| DATABASE_URL | Main database. Defaults to app-local SQLite when unset in both the process and .env. |
| WAREHOUSE_DATABASE_URL and ASSETS_DATABASE_URL | Optional database overrides. With SQLite main, defaults are the workspace warehouse database and app-local assets database. With PostgreSQL main, both default to the main server database. Auxiliary overrides need their own appropriate tables. |
| PROJECT_DIR, DATASET_PATH, DATA_UPLOAD_DIR | Workspace, legacy CSV, and stored upload directory. |
| SOAR_HOST and SOAR_PORT | Defaults are 127.0.0.1 and 8090. Only localhost or 127.0.0.1 binding is supported. |
| MINIFLOW_UPLOAD_MAX_BYTES | Raw upload ceiling. Defaults to 1 GiB. A smaller positive data_upload_max_bytes in config.json takes precedence. The legacy multipart path is capped at 10 MiB. |
| MINIFLOW_ALLOW_PRIVATE_API | Setting 1 permits private REST endpoints. Keep it unset for untrusted source URLs. |
| MINIFLOW_LOG_DIR | Override the directory for rotating file logs. |
| data_api_timeout_seconds, data_api_max_bytes, data_ingest_batch_size | REST timeout, REST response byte limit, and ingestion batch size from config.json. |
| POSTGRES_PORT and Compose database variables | Host PostgreSQL port, administrator settings, and application role settings. Use .env.example as a template. |

Process environment values take precedence over .env. The local service rejects non-loopback clients, external Host and Origin values, and forwarding headers. It supports password-hashed accounts, expiring sessions, and role checks, but workspace scoping is incomplete across resource APIs. TLS termination and production authentication hardening are not included. Keep it on a trusted local machine. See [SECURITY.md](docs/SECURITY.md).

## Verification and project map

Run tests with the isolated harness. It creates temporary application, warehouse, assets, upload, and log paths.

    python -B tools\run_tests.py

PostgreSQL integration is opt-in. Set MINIFLOW_TEST_POSTGRES_URL to a **disposable, empty** database named miniflow_test_*. The integration test populates it, tests migration and rollback, and runs a stream. The harness leaves it available for inspection. Use a fresh target for subsequent runs.

To run only the PostgreSQL migration and concurrent-stream integration test, use the same isolated runner and a fresh disposable target:

    python -B tools\run_tests.py -k test_postgres_migration_rollback_json_timestamps_and_stream_execution

The test starts the built-in and custom streams before waiting for either run to finish. It verifies both complete and retain independent checkpoints.

| Path | Responsibility |
|---|---|
| run.py, server.py, index.html | Startup, HTTP and dashboard |
| engine.py, core/engine.py, pipelines.py | DAG orchestration, immutable run-version definitions, and workflow handlers |
| pipelines.py, streaming.py, quality/ | Workflow definitions, replay processing, and validation |
| generic_data.py, connectors/ | Dataset operations and source adapters |
| db.py, schema/, kafka.py, tools/ | Database migrations, optional Kafka delivery, and sample-data tooling |
| docker-compose.yml, docker/postgres/ | Local PostgreSQL service and role initialization |
| tests/, tools/run_tests.py | Isolated SQLite, PostgreSQL, HTTP, and workflow tests |

Workflow configuration creates a named instance of a vetted template. A visual DAG authoring tool, distributed workers, external response actions, production authentication, and automatic database retention are outside the current implementation.
