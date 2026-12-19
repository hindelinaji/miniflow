# MiniFlow Architecture

## Components

- `run.py` and `server.py`: local loopback startup, HTTP API, security hooks, and dashboard.
- `engine.py`: custom workflow DAG, task execution, retries, timeout, scheduling, recovery, pools, workers, authentication, and immutable workflow version registration. Run details use the dependency snapshot recorded for that run.
- `pipelines.py`: vetted workflow templates and SOC/DataOps task functions.
- `streaming.py` and `stream_progress.py`: CSV replay, checkpoints, pause, resume, replay, and stream health.
- `db.py`: SQLite/PostgreSQL abstraction and numbered migrations.
- `generic_data.py` and `connectors/`: CSV, JSON, REST, upload, SQL, and future-source adapters.
- `quality/`: quality policy validation.
- `kafka.py`: optional `confluent-kafka` consumer, event validation, durable event/DLQ storage, manual offset commits, and reconnect handling. Kafka is not required for SQLite startup; broker behavior is only verified with a real broker.
- `index.html`: plain HTML/CSS/JavaScript dashboard.

## Execution lifecycle

Creation -> template/configuration -> DAG validation -> persisted workflow version -> manual or scheduled trigger -> queued run -> task graph -> process execution -> persistence -> retry/timeout/cancel/recovery -> history and export.

## Data lifecycle

Source -> bounded extraction -> original payload preservation -> bronze staging/raw persistence -> silver normalization and quality -> gold aggregate/warehouse load -> lineage, quarantine, and profiling.

## SOC lifecycle

Event -> normalization -> detection -> reputation enrichment -> alert/risk evaluation -> playbook -> approval boundary -> simulated response -> audit.

## Database

SQLite is the default. PostgreSQL 16 is the optional backend target through the same parameter abstraction and numbered migration mechanism; mark runtime compatibility unverified when no disposable PostgreSQL integration database is available.
