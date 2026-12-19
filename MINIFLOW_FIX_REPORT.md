# MiniFlow targeted fix report

**Scope** · F1, F4 and F6 from [MINIFLOW_TECHNICAL_AUDIT.md](MINIFLOW_TECHNICAL_AUDIT.md).  
**Environment** · Windows, Python 3.13, Chromium, native PostgreSQL 18.4 and Apache Kafka 4.1.2. All runtime tests used isolated data paths, ports and, for Kafka, a dedicated topic and group.

| Finding | Implementation | Verification |
| --- | --- | --- |
| F1 · Kafka Docker connectivity | **FIXED** | **NOT TESTED** for host-to-Redpanda metadata and delivery through Docker because Docker Desktop's Linux engine was unavailable. Rendered Compose configuration and the separate native Kafka application test both **PASS**. |
| F4 · Runtime parameter validation | **FIXED** | **PASS**. HTTP 400 names unsupported parameters and rejected requests create zero runs. Valid scheduler, rerun, recovery and ingestion paths were exercised. |
| F6 · Batch page parameters | **FIXED** | **PASS**. Chromium submitted six real batch runs and verified successful task graphs and persisted parameters. It also verified missing/invalid dates and scheduling guidance. |

## F1 · Kafka Docker connectivity

The old listener returned the Compose service hostname in Kafka metadata even when the client bootstrapped through the Windows host port. The Compose broker now binds two named listeners. The internal listener advertises kafka:9092. The external listener advertises 127.0.0.1:19092 and only its matching container port is published to the host loopback. The optional profile, Kafka volume, default topic/group and checkpoint code are preserved. This follows the separate internal/external listener model. [Redpanda listener example](https://docs.redpanda.com/current/get-started/quick-start/)

- **Static PASS.** docker compose --env-file .env.example --profile kafka config --quiet exited successfully. The new automated test checks the rendered listener bindings, advertised endpoints, loopback mapping, Kafka profile and persisted volume mount.
- **Native application PASS.** A temporary Apache Kafka 4.1.2 broker advertised 127.0.0.1:2040 to the host. MiniFlow's sample publisher sent three messages to miniflow.fixes. SQLite stored valid offsets 0–2 and a DLQ row at offset 3 with “Invalid timestamp field: timestamp.” After restarting the consumer with the same group, offset 4 was stored. Persisted progress reported committed offset 5, four accepted and one rejected. This verifies MiniFlow's producer/consumer path against a live broker.
- **Container runtime NOT TESTED.** Docker reported that its dockerDesktopLinuxEngine named pipe did not exist. Native broker verification does not validate the Compose port mapping at runtime or the specific Redpanda image.

## F4 · Runtime parameter validation

The engine previously copied supplied keys before validating the declared keys. It now checks the submitted names against the selected pipeline's parameter schema before opening the run-creation path. The existing validator still applies defaults, required flags, type conversion and value constraints. Trigger, Batch, replay and dataset-ingest routes pass runtime arguments through that check. The Batch route also requires its params member to be a JSON object. The Pipelines and Batch forms display the validation message in their status areas.

Reruns and resumes recover declared values from saved runs, including runs created before strict validation. The engine attaches rerun_of itself using the source run ID after validating user input. A caller supplying rerun_of in the runtime JSON receives HTTP 400. No saved run parameters or workflow definitions are rewritten.

- **HTTP PASS.** Tests rejected invented and rerun_of with “Unknown parameters: invented, rerun_of,” rejected missing days and non-object Batch params, and preserved the error for an invalid error_policy. Stream and dataset-ingest requests rejected misspelled keys. The test queried execution history after all rejections and found zero runs.
- **Legacy rerun PASS.** A test inserted a historical ignored key and stale rerun metadata, then performed two successive reruns. Each kept the declared limit, recorded its own immediate source and continued from the next checkpoint.
- **Scheduling and recovery PASS.** The isolated HTTP runtime at 127.0.0.1:2039 configured and executed cron run #1 and interval run #2, then disabled both. CSV run #4 paused at offset 4, unpaused and stopped at offset 8. The server was terminated during finite continuation #6. After restart it recovered #6 and resumed as #8 from the committed offset 18. The final database contained 32 stream events and 32 distinct offsets in that generation.
- **Other entry points.** Fixed-purpose launchers such as sample workflows continue to assemble their defined payloads. Transport fields such as pipeline, mode and replay confirmation are separate from runtime parameter names.

## F6 · Batch parameters and scheduling

The Batch button previously sent an empty object for every pipeline. The Batch form now reads the selected pipeline's published parameter schema, places required inputs inline and groups optional inputs under the existing disclosure pattern. The dataset picker reuses the matching rules from Pipelines. Date ranges use date controls; selective days accept comma-separated ISO dates. Blank optional fields are omitted so template and engine defaults apply. Successful submission opens Execution History; request errors stay inline and execution failures appear in run details.

The general Pipelines schedule form identifies required parameters with no saved default and blocks enabling a schedule until those defaults are configured on a template instance. Disabling a schedule remains available. The engine's existing schedule validation remains authoritative.

- **Browser PASS.** The isolated test checked missing days and an invalid February date before submission. It then launched backfill_selective (including optional attack_type), backfill_range, reprocess_selective (multiple days), generic_ingest (selected CSV dataset), etl_cyber and elt_cyber. Each POST returned 202 and opened a successful graph in Execution History. The test compared each stored run payload with the selected fields and verified defaults such as chunk_size=3 and error_policy=fail. The forms produced zero uncaught JavaScript errors.
- **Scheduling UI PASS.** Chromium selected generic_ingest, found that enabling its schedule without a saved dataset_id disabled Save schedule, and confirmed the button became available again after unchecking Enabled.
- **Test isolation corrections.** The initial browser run exposed a test-only upload-directory mismatch between the test server and Windows-spawned workers. The fixture now gives both the same path. The combined suite also exposed a pre-existing parameter-range test that mutated the shared backfill_selective definition. That test now uses a copy, retains its default assertion, and also checks out-of-range rejection.

## Modified files

| File | Change |
| --- | --- |
| [docker-compose.yml](docker-compose.yml#L18) | Internal/external listener bindings, metadata addresses and external port mapping. |
| [.env.example](.env.example) | Host versus Compose-network broker address guidance. |
| [docs/KAFKA_SETUP.md](docs/KAFKA_SETUP.md) | Start, metadata check and stop commands for the two listeners. |
| [engine.py](engine.py#L435) | Shared parameter name validation and handling of saved rerun parameters and internal lineage. |
| [server.py](server.py#L701) | Preserve submitted ingest options for validation and enforce an object for Batch run params. |
| [index.html](index.html#L1018) | Batch form, shared dataset selection, inline feedback, history navigation and schedule guidance. |
| [tests/test_batch_streaming.py](tests/test_batch_streaming.py#L19) | Compose listener regression using rendered config without launching containers. |
| [tests/test_core.py](tests/test_core.py#L335) | Isolate the existing range test's pipeline fixture and assert range rejection. |
| [tests/test_server.py](tests/test_server.py#L45) | HTTP rejection/no-run regression and opt-in Chromium Batch regression. |
| [tests/test_upgrade.py](tests/test_upgrade.py#L475) | Saved run parameter, chained rerun lineage and checkpoint regression. |

## Regression results

| Check | Result |
| --- | --- |
| Focused F1 tests | **PASS**, 10 tests, including Compose validation and the existing mocked Kafka durability tests. |
| Focused F4 tests | **PASS**, 2 tests for HTTP validation and legacy/chained reruns. |
| Focused F6 test | **PASS**, 1 Chromium test with six successful workflow cases. |
| Complete repository suite with optional Chromium enabled | **PASS**, 91 discovered, 90 passed, 1 skipped, 0 failed in 284.111 s. The skipped PostgreSQL case passed in the separate run below. |
| Native PostgreSQL | **PASS**, 1 separately executed integration test in 13.967 s. It covered migration/rollback, JSON/timestamps, independent streams and ELT on PostgreSQL 18.4. |
| Independent runtime | **PASS** for actual cron/interval execution, template configuration, CSV pause/unpause and crash recovery, native Kafka delivery/continuation and data quality. The sample quality run #3 wrote 10 quarantine records. |

The existing suite exercises trigger rules, DAG history, task monitoring, retry, real task timeout, cancellation, checkpoint behavior, API contracts and quality/ingestion. Docker service networking remains the blocked check. No Docker volume, application code outside the three findings, or existing user data was modified.


## Start and demonstrate

From the repository root in a dedicated PowerShell session, start an isolated SQLite demonstration. Choose an unused port if 18090 is taken.

~~~powershell
$demo = Join-Path ([IO.Path]::GetTempPath()) ("miniflow-fix-demo-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $demo | Out-Null
$dbPath = $demo.Replace('\','/')
$env:PROJECT_DIR = $demo
$env:DATABASE_URL = "sqlite:///$dbPath/main.db"
$env:WAREHOUSE_DATABASE_URL = "sqlite:///$dbPath/warehouse.db"
$env:ASSETS_DATABASE_URL = "sqlite:///$dbPath/assets.db"
$env:DATA_UPLOAD_DIR = Join-Path $demo 'uploads'
$env:MINIFLOW_LOG_DIR = Join-Path $demo 'logs'
$env:DATASET_PATH = (Resolve-Path .\data\raw\cybersecurity_attacks.csv).Path
$env:SOAR_HOST = '127.0.0.1'
$env:SOAR_PORT = '18090'
$env:MINIFLOW_KAFKA_ENABLED = '0'
.\.venv\Scripts\python.exe -B run.py
~~~

Open http://127.0.0.1:18090. In **Pipelines → Batch**, choose backfill_selective, enter 2025-01-01 and select **Start batch**. Repeat with backfill_range using 2025-01-01 to 2025-01-02, or with reprocess_selective using both comma-separated dates. For generic_ingest, add a CSV or JSON dataset under **Data import** first and select it in the Batch form. Run etl_cyber or elt_cyber with defaults and examine the tasks in Execution History.

While the isolated server is running, another PowerShell session can reproduce F4:

~~~powershell
$api = 'http://127.0.0.1:18090'
Invoke-RestMethod -Method Post -Uri "$api/api/trigger" -ContentType 'application/json' -Body '{"pipeline":"etl_cyber","params":{"unknown_option":true}}'
# Expect HTTP 400 and "Unknown parameters: unknown_option".
~~~

When Docker Desktop is available, install the optional Kafka client if needed, then start only the Kafka service. The env example can be used for interpolation in this Kafka-only command when no local .env exists. If you already use a local .env, omit the explicit --env-file flag to keep your existing Compose settings.

~~~powershell
.\.venv\Scripts\python.exe -m pip install -r requirements-kafka.txt
docker compose --env-file .env.example --profile kafka config --quiet
docker compose --env-file .env.example --profile kafka up -d --wait kafka
.\.venv\Scripts\python.exe -B -c "from confluent_kafka.admin import AdminClient; print([(b.host,b.port) for b in AdminClient({'bootstrap.servers':'127.0.0.1:19092'}).list_topics(timeout=10).brokers.values()])"
~~~

Expect [('127.0.0.1', 19092)]. Stop the isolated app with Ctrl+C, then set the following variables in its same shell and restart it. The topic name is shared between the producer endpoint and consumer. Supply a fresh suffix for repeat demos with isolated offsets.

~~~powershell
$env:MINIFLOW_KAFKA_ENABLED = '1'
$env:MINIFLOW_KAFKA_BROKERS = '127.0.0.1:19092'
$demoId = [guid]::NewGuid().ToString('N')
$env:MINIFLOW_KAFKA_TOPIC = "miniflow.fix-demo.$demoId"
$env:MINIFLOW_KAFKA_GROUP = "miniflow.fix-demo.$demoId"
docker compose --env-file .env.example --profile kafka exec -T kafka rpk topic create $env:MINIFLOW_KAFKA_TOPIC -X brokers=kafka:9092
.\.venv\Scripts\python.exe -B run.py
~~~

From another shell, start the consumer, publish three samples, and inspect stored offsets. Wait for persistence before stopping and restarting the consumer.

~~~powershell
$api = 'http://127.0.0.1:18090'
Invoke-RestMethod -Method Post -Uri "$api/api/kafka/start" -ContentType 'application/json' -Body '{}'
Invoke-RestMethod -Method Post -Uri "$api/api/sample-data/run" -ContentType 'application/json' -Body '{"mode":"kafka_publish","limit":3}'
Invoke-RestMethod "$api/api/kafka/events?limit=10"
Invoke-RestMethod -Method Post -Uri "$api/api/kafka/stop" -ContentType 'application/json' -Body '{}'
~~~

Run the suite with .\.venv\Scripts\python.exe -B tools\run_tests.py. For the real browser regression, make Playwright available to that interpreter, set MINIFLOW_TEST_BROWSER to a Chromium executable and add -k test_batch_form_runs_parameterized_workflows for a focused run. For PostgreSQL, set MINIFLOW_TEST_POSTGRES_URL to a disposable miniflow_test_* database and add -k test_postgres_migration_rollback_json_timestamps_and_stream_execution.

