# MiniFlow technical and functional audit

**Audited revision** · 0c3b407ecc0af6c762ea0e6e2cb4d36c18a6d3fc, branch main  
**Environment** · Windows, PowerShell, Python 3.13.7, existing .venv, Chrome via temporary Playwright  
**Date** · 2026-12-19. Evidence timestamps are UTC unless specified.

## 1. Executive verdict

**MiniFlow is a genuine single-host workflow orchestrator.** HTTP requests and schedules create durable runs. Its executor validates dependency graphs, starts separate Python processes, enforces prerequisite and concurrency rules, records attempts, and exposes the graph and logs through the dashboard. ETL and ELT transformed actual CSV input and populated SQL tables. CSV replay processed records continuously, retained progress across process death, and resumed without repeating committed offsets within the tested generation.

**Academic verdict** · Six mandatory requirements passed in the tested scope. DAG creation is partial because users can create named, versioned instances of vetted templates while new graph structures require Python. CSV replay and native Kafka both processed real data. A broker-backed DAG would be additional scope because Kafka runs as a separate consumer.

The main presentation risks are silent acceptance of unknown run parameters, documentation that promises quarantine for cyber ETL/ELT where the implementation only writes run errors, and treating the Compose port mapping as proof of Kafka host connectivity. An ELT run can also commit raw input before the downstream clean publication fails. The project is suitable for a local academic demonstration after these limitations are either corrected or explicitly scoped in the demo.

### Scope and evidence

The checkout was inspected before tests. The existing runner used temporary SQLite, warehouse, assets, upload, and log paths. The separate PostgreSQL and Kafka integrations used native loopback services and temporary storage. Independent tests started isolated loopback servers, copied the synthetic replay fixture, drove HTTP and a real headless Chrome browser, issued SQLite reads, and killed only audit process trees for crash tests. The normal app on port 8090 was outside the test target. Run IDs under **main** refer to the same isolated app database on port 8266. The **failure fixture** used a different isolated database on port 15900. IDs from different databases are unrelated. Tests marked source inspection were evaluated through code and documentation. Timing evidence has whole-second precision in SQL and the browser.

## 2. Architecture

| Layer | Entry points and responsibility |
| --- | --- |
| Startup and lifecycle | [run.py:9](run.py#L9) launches the server or calls the explicit seed command. [server.py:987](server.py#L987) waits for the database, binds loopback, acquires a runtime lock, constructs the engine and starts the dispatcher. [db.py:329](db.py#L329) implements the one-owner guard. |
| UI and API | [index.html:36](index.html#L36) is one HTML/CSS/JavaScript application. It polls every three seconds while visible and submits JSON requests. [server.py:286](server.py#L286) and [server.py:567](server.py#L567) implement routes and permission hooks on ThreadingHTTPServer. |
| Registry and DAG definitions | [pipelines.py:68](pipelines.py#L68) defines Task and Pipeline dataclasses. [pipelines.py:779](pipelines.py#L779) constructs the vetted registry. [pipelines.py:896](pipelines.py#L896) checks names, edges, cycles, priority, and pools. [engine.py:161](engine.py#L161) versions graph metadata; [engine.py:212](engine.py#L212) clones vetted definitions with default values and allowed task settings. |
| Orchestration | [engine.py:304](engine.py#L304) validates inputs, locks the concurrency scope, creates the queued run and starts a thread. [engine.py:575](engine.py#L575) polls schedules once per second. [engine.py:642](engine.py#L642) selects runnable tasks by dependency, trigger rule, and priority. Each run has a bounded thread pool, and configured resource pools use local semaphores. [engine.py:812](engine.py#L812) tracks attempts and backoff. [engine.py:901](engine.py#L901) starts a spawned process and drains its messages. |
| Persistence | [db.py:288](db.py#L288) selects SQLite or PostgreSQL by database role. [db.py:506](db.py#L506) initializes migrations 1–7. SQLite uses WAL on the main database and enables foreign keys on connections. Main storage holds operational metadata, ELT tables, imported data and stream records. The SQLite warehouse can be separate and holds clean ETL/totals. Configurable auxiliary URLs can point elsewhere. |
| Data path | [pipelines.py:183](pipelines.py#L183) and [pipelines.py:263](pipelines.py#L263) extract and normalize legacy cyber CSV. [generic_data.py:541](generic_data.py#L541) and [connectors/__init__.py:52](connectors/__init__.py#L52) implement dataset ingest and source adapters. [sample_demos.py:242](sample_demos.py#L242) provides action-backed examples. [streaming.py:189](streaming.py#L189) persists CSV-replay batches. [kafka.py:125](kafka.py#L125) consumes Kafka messages in a separate service thread. |
| Compatibility modules | [core/engine.py](core/engine.py) re-exports the active engine. Repository search found no runtime callers of the separate ExecutionContext, WorkerRegistry, or scheduler helpers in core/. [pipelines/__init__.py:7](pipelines/__init__.py#L7) loads top-level pipelines.py as a compatibility module, so the package import and legacy registry resolve to the same definitions. The package adds active stream runner and checkpoint helpers, generic batch dispatch and watermark helpers, plus thin extraction, transform, load and stream wrappers. The generic runner is exercised through generic_ingest; standalone helpers should not all be presented as active execution paths. |

~~~mermaid
flowchart LR
    UI["Browser dashboard"] --> API["Loopback HTTP API"]
    API --> E["Engine"]
    S["Interval and cron poller"] --> E
    A["Alert dispatcher"] --> E
    T["Python task registry"] --> E
    E --> Q["Per-run thread pool"]
    Q --> P["Spawned Python task processes"]
    E <--> M[("Main metadata and event database")]
    P --> M
    P --> W[("ETL warehouse")]
    K["Optional Kafka service thread"] --> M
    M --> API
~~~

~~~mermaid
flowchart LR
    C["Bundled or selected cyber CSV"] --> X["Extract to run staging"]
    X --> Y["ETL normalize and validate"]
    Y --> W[("Warehouse clean_attacks")]
    X --> R[("ELT raw_attacks")]
    R --> L[("ELT clean_attacks_elt")]
    D["CSV / JSON / REST / configured SQL sources"] --> G["Generic ingest, mapping and quality"]
    G --> E[("Dataset records, quality and watermark")]
    C --> S["Paced CSV replay"]
    S --> B[("Stream events, routed alerts and checkpoint")]
    K["Kafka broker"] --> N["Kafka validation and manual commits"]
    N --> H[("Kafka events or dead-letter records")]
    W --> V["History and monitoring"]
    L --> V
    E --> V
    B --> V
    H --> V
~~~

A task becomes runnable after all declared predecessors have reached a terminal state, then its trigger rule decides whether it starts. Defaults are two worker threads per run and one active run per pipeline. Batch template families and declared concurrency groups can share a cap, while named streams can be independent. Results can be passed as an XCom-like dictionary and persisted in xcom. Execution starts from the live Python callable definitions. Workflow versions preserve graph metadata for history, including dependency edges. They are insufficient to replay an old revision of Python task code.

## 3. Complete built-in pipeline inventory

Arrows indicate direct dependencies. The scheduler is disabled initially for each registry entry regardless of the interval shown. “Cyber CSV” is the bundled compatibility file at data/raw/cybersecurity_attacks.csv, an uploaded compatible CSV where accepted, or the configured DATASET_PATH as applicable. Inventory is from [pipelines.py:765](pipelines.py#L765), [pipelines.py:779](pipelines.py#L779), [sample_demos.py:242](sample_demos.py#L242), and [pipelines/streaming/runner.py:6](pipelines/streaming/runner.py#L6).

| Name | Kind / default interval | Tasks and dependencies | Source and destination |
| --- | --- | --- | --- |
| etl_cyber | Batch / 120 s | extract → transform → validate → load | Configured or selected cyber CSV → run CSVs → warehouse clean_attacks. |
| elt_cyber | Batch / 120 s | extract → load_raw → transform_sql | Configured or selected cyber CSV → raw_attacks → SQL clean_attacks_elt. |
| resilience_demo | Batch / 300 s | flaky_extract, process_day, slow_task are roots → report depends on all three and is always eligible after they finish | Controlled retry and sleep fixtures; configured cyber CSV → warehouse day totals and test logs. |
| backfill_incremental | Batch / 60 s | run | Configured cyber CSV, MAX(day) from daily_attacks → later days in the warehouse. |
| backfill_selective | Batch / manual | run | Configured cyber CSV and required days, optional attack type → daily_attacks upsert. |
| backfill_range | Batch / manual | run | Configured cyber CSV and required start/end → chunked daily_attacks upsert. |
| reprocess_selective | Batch / manual | run | Configured cyber CSV and required days → transactional replacement of those daily aggregates. |
| reprocess_errors | Batch / 300 s | inject_errors → detect → fix | Intentionally changed warehouse counts and cyber CSV reference → corrected day aggregates. |
| long_job | Batch / 600 s | work | Synthetic timed loop → real worker lifecycle, progress logs and cancellation. |
| stream_cyber | Stream / manual | stream_consumer | Cyber CSV, explicit bundled source or selected compatible dataset → stream_events, alerts/history and stream_progress. |
| generic_ingest | Batch / manual | ingest_dataset | Required dataset ID for file, sample, REST JSON or named SQL source → dataset_events, lineage, quality, ingestion history, optional watermark and rule output. |
| sample_customers_orders_etl | Batch / manual | extract_validate_join_load | Bundled customers.csv and orders.csv → validated Python join and per-run dataset output. |
| sample_products_orders_elt | Batch / manual | load_raw → transform_sql | Bundled products.json and orders.csv → sample_demo_stage → SQL join and per-run output. |
| sample_data_quality | Batch / manual | validate_quarantine_publish | Clean and deliberately invalid customers, orders and products → per-run output datasets, quality and quarantine. |
| sensor_demo | Batch / manual | wait_for_file → wait_for_sql | Local file condition and warehouse data condition → task results and logs. Direct sensor demo execution was not performed. |
| data_quality_demo | Batch / 300 s | null_rate → duplicates | Configured or selected cyber CSV → data_quality measurements. Legacy checks execute in the suite. |
| respond_ddos | Playbook / manual or alert | detect → enrich → decide → block_ip → notify → create_ticket | Persisted alert, local enrichment and threshold → simulated response records and local ticket. |
| respond_malware | Playbook / manual or alert | detect → enrich → decide → isolate_host → notify → create_ticket | Same inputs with a local simulated host-isolation record. |
| respond_intrusion | Playbook / manual or alert | detect → enrich → decide → block_ip → notify → create_ticket | Same inputs with a local simulated block record. |

The Kafka consumer and sample publisher are service/utility operations outside the count of 19. The alert simulator samples a source row, and response actions are simulated. The lifecycle, database effects, and event-driven dispatch around them are real. The demo fixtures do not exercise a live firewall, endpoint agent, reputation provider, or notification integration.

## 4. Minimum-requirements compliance matrix

| Requirement | Status | Procedure, expected result and observed evidence | Limitation or failure reproduction |
| --- | --- | --- | --- |
| 1. Create DAGs | **PARTIAL** | Saved browser_etl in Chrome and audit_etl via POST /api/pipelines. Expected a named persisted graph with original dependencies and overrides. audit_etl stored error_policy=continue and load settings retries=1, timeout=12, priority=4. Registry returned all four tasks in order; DB configuration remained after server restart. [engine.py:212](engine.py#L212), [server.py:757](server.py#L757). | Set tasks.load.depends_on=[] in a template configuration. HTTP 400 says task overrides accept only retries, timeout and priority. Register new structures in trusted Python code. |
| 2. Visualize DAGs | **PASS** | Opened main run #1 in the browser and compared its SVG and /api/run/1 to task_runs. Four successful nodes, left-to-right x=28/308/588/868 and three exact edges: extract → transform → validate → load. The workflow-version test checks historical dependency stability. [index.html:463](index.html#L463), [engine.py:1685](engine.py#L1685). | Visualization opens in execution history. Pipeline configuration has no pre-run graph editor or graph preview. |
| 3. Trigger manually | **PASS** | Clicked Start run in Chrome and separately sent POST /api/trigger. The UI call returned HTTP 200 with run #1; API ETL/ELT runs #9–12 all completed successfully and yielded real SQL rows. [index.html:857](index.html#L857), [server.py:899](server.py#L899). | Unsupported keys in run parameter JSON are silently retained; see F4. |
| 4. Schedule automatically | **PASS** | Enabled real cron and interval schedules. Cron #6 triggered automatically at 12:39:00, matching the saved minute slot, despite a configured 1-second interval. Three-second interval runs #7 and #8 started at 12:39:16 and :24, after the preceding tasks and the concurrency limit allowed another run. Both completed. Runs stayed at #6–8 during a 4.2-second observation after disable. [engine.py:496](engine.py#L496), [engine.py:575](engine.py#L575). | Cron is minute-granular, missed slots are skipped, and a long active run delays intervals. No catchup. A blocked family can consume a claimed slot. UI exposes UTC while API can accept an IANA zone where host zone data is available. |
| 5. Monitor tasks | **PASS** | Selected load on the graph for #1. UI and DB showed success, attempt 1, start 12:37:58, end 12:37:59, duration 1 s and 100 examined/accepted/stored. Browser displayed Attempt 1/1 and LOAD: 100 rows in clean_attacks. Failure, retry and cancellation detail was checked separately. [server.py:164](server.py#L164), [engine.py:812](engine.py#L812), [index.html:533](index.html#L533). | Dashboard uses sanitized logs, errors and metrics. The raw API has more technical detail. Short durations can display as 0 s. |
| 6. Process batches | **PASS** | Triggered cyber ETL and ELT twice with the bundled 100-row CSV. ETL, ELT raw and ELT clean each held 100 rows. Both clean destinations had 33 high-severity flags and hours 0–1. Sample ETL #13 and sample SQL ELT #14 published 50 rows each. [pipelines.py:344](pipelines.py#L344), [pipelines.py:381](pipelines.py#L381). | Validated the supplied fixture and SQL counts. Failure between ELT stages exposes raw and clean versions of different ages. |
| 7. Process streams | **PASS** | Started, paused, unpaused and stopped main run #2 through the browser. Tested checkpoint continuity, forced restart, manual resume and confirmed reset by API/SQL. A live native Kafka test independently verified producer, consumer, DLQ and continuation. [streaming.py:189](streaming.py#L189), [streaming.py:220](streaming.py#L220), [engine.py:394](engine.py#L394). | CSV is local, paced and cyclic. Kafka is a separate consumer, without DAG history or CSV controls. See §6 for live-broker and Compose scope. |

## 5. Detailed functional and reliability tests

All tests below use temporary data. **PASS** means observed behavior met the stated expectation. **FAIL** identifies an observed functional or documented-behavior discrepancy. **PARTIAL** indicates meaningful behavior with a coverage or capability limit. **NOT TESTED** indicates an unexecuted check.

| Test and scope | Status | Procedure and expectation | Observed evidence / reproduction |
| --- | --- | --- | --- |
| Repository test suite | **PASS** | Run the existing isolated unittest harness. Expect SQLite paths to pass and optional backends to be explicitly skipped when unavailable. | 87 discovered, 86 passed, 1 PostgreSQL skip, 0 failures in 229.111 s. PostgreSQL was subsequently attempted as a separate native integration check. [tools/run_tests.py:11](tools/run_tests.py#L11). |
| Cycle and invalid graph rejection | **PASS** | Exercise the developer registry using the existing cycle, missing dependency and invalid definition tests. Expect validation before a run is queued. | test_cycle_detection and test_invalid_pipeline_definition_is_rejected passed. test_dag_trigger_rules_parallelism_and_pool_limits also proves the executor honors its ready rules and priority setup. [tests/test_core.py:65](tests/test_core.py#L65), [tests/test_core.py:212](tests/test_core.py#L212), [tests/test_core.py:461](tests/test_core.py#L461). |
| Parallelism, dependency rules and bounded pools | **PASS** | Use the controlled engine test with a two-root barrier, a serial pool, a join and failing branch. Verify task-level outcomes and XCom inputs. Compare with real spawned tasks in resilience_demo and the serial ETL history. | Suite verifies both roots reached the barrier, pool occupancy never exceeded one, join received both keys, all_done/one_failed ran, none_failed skipped and default was upstream_failed. The controlled case replaces _run_task; use the real process timeline from the resilience run below as complementary evidence. |
| Retry, exponential backoff and real timeout | **PASS** | Inject the first-attempt failure in resilience_demo and exercise the real worker timeout and cancellation tests. Expect attempt records and increasing retry delays. | The existing real _run_task test persisted two attempts, enforced a 0.1-second slow task timeout and honored a stop event. The controlled backoff test passed [tests/test_core.py:483](tests/test_core.py#L483). The independent demo call uses simulated timeout injection; it verifies state handling separately from the real timeout test. |
| Downstream failure and fail-fast | **PASS** | Give the failure-fixture ETL an allowed-protocol rule and restrict to TCP after changing the first source row. Expect the first bad row to be recorded and no warehouse load. | extract succeeded, transform failed, validate/load became upstream_failed. Error row 1 reported protocol outside allowed values, warehouse file absent. Suite independently verifies both ETL and ELT fail before publishing on malformed input, with raw count 0. [tests/test_upgrade.py:135](tests/test_upgrade.py#L135). |
| Continue and actual quarantine | **PARTIAL** | Run the same cyber ETL with error_policy=continue. Compare record_errors and quarantine. Run the separate sample domain-quality workflow. | Cyber ETL loaded 33 TCP rows, wrote 67 rejected rows to record_errors and wrote zero rows to quarantine. Sample quality #4 and #15 each examined 88, accepted 78, rejected/quarantined 10, and computed 88.64%. Two runs produced 20 actual quarantine rows. [pipelines.py:248](pipelines.py#L248), [quality/__init__.py:210](quality/__init__.py#L210), [sample_demos.py:356](sample_demos.py#L356). |
| ELT stage failure and consistency | **FAIL** for cross-stage publication | In a fresh DB run ELT, change first protocol TCP → SCTP in a copied CSV, inject failure in transform_sql, rerun. If the clean table is consumed as the result of the latest raw load, both should agree or be explicitly versioned. | Failure fixture #1 succeeded and #2 failed. raw_attacks showed SCTP and clean_attacks_elt still showed TCP. Each stage is independently transactional. Raw staging is already committed when the downstream transformation fails. [pipelines.py:381](pipelines.py#L381). |
| Duplicate prevention and repeated processing | **PASS** | Run cyber ETL/ELT twice and trigger a second long_job during the first. Exercise concurrent slot claims and data identities through the existing tests. | ETL and ELT destinations held 100 rows after repeat. Existing suite confirms interval and cron claims succeed once each under parallel claims, concurrent dataset ingest returns conflict, and matching source identities update in place. [tests/test_core.py:379](tests/test_core.py#L379), [tests/test_server.py:326](tests/test_server.py#L326), [tests/test_generic_ingestion.py:205](tests/test_generic_ingestion.py#L205). |
| Watermarks and incremental ingestion | **PASS** | Run sample incremental ingestion twice with the same file, then rely on the separate tests for changed data and a rejected row. Expect a durable first watermark, zero new rows on repeat and no watermark advance on failure. | Main #16 processed 20 rows. Repeat #17 processed zero and retained 20 rows. Stored watermark was 2025-01-20T00:00:00.000000+00:00 with key INC000020. The suite passed changed-row upsert and failed-run watermark checks. [pipelines/batch/incremental.py:35](pipelines/batch/incremental.py#L35), [generic_data.py:504](generic_data.py#L504), [tests/test_generic_ingestion.py:205](tests/test_generic_ingestion.py#L205). |
| Date backfill and repair | **PASS** | Run incremental twice, selective for 2025-01-01, range January 1–3, selective recompute and inject/detect/fix. Expect sample aggregates to agree with the fixture after repair. | Main #18–23 succeeded. SELECT day,attack_type,nb FROM daily_attacks returned 2025-01-01 with Credential Access, Policy Violation, Reconnaissance and Service Probe at 25 each. Only January 1 was populated in the input. [pipelines.py:475](pipelines.py#L475). |
| Abrupt batch interruption, history and rerun | **PASS** | Start long_job, wait for its task to be running, kill the temporary server tree, restart against the same SQLite database. Expect interrupted terminal history and a full-rerun path. | Failure fixture #5 was recovered as failed/interrupted. POST /api/runs/resume returned HTTP 409 with “This workflow can only be rerun from the beginning.” /api/runs/rerun returned 202 plus new #6, full_rerun. The new run was explicitly stopped. [engine.py:258](engine.py#L258), [engine.py:394](engine.py#L394). |
| Imported sources and record replay | **PASS** for exercised connectors | Run existing live-loopback REST and SQL ingestion tests and the sample/HTTP fixture tests. Expect mapped data and diagnostics to persist. | test_database_ingestion_and_real_http_stream_rerun_and_csv, test_rest_connector_reads_json_with_explicit_private_api_opt_in, streamed-upload tests and sample tests passed. Third-party network APIs and arbitrary database connector authoring were outside the exercised cases. [tests/test_upgrade.py:297](tests/test_upgrade.py#L297), [tests/test_generic_ingestion.py:279](tests/test_generic_ingestion.py#L279). |
| CSV wrap and source change | **PASS** | Replay 105 records from the 100-row file, then touch the copied source and request continuation. Expect monotonic offsets across the wrap and a changed-source refusal. | Failure-fixture stream stored 105 distinct offsets and 100 distinct source IPs. Offsets 1 and 101 had the same source IP from the file. Touching the file returned HTTP 400 and required a new stream or explicit replay. This proves file identity is bound to the checkpoint and illustrates intentional payload repetition across loops. [streaming.py:53](streaming.py#L53), [streaming.py:79](streaming.py#L79). |
| Legacy SQLite migration and lock | **PASS** | Open old SQLite schemas with seeded records, upgrade, and attempt to obtain a second runtime lock. Expect preserved rows and a single writer owner. | Legacy and v6/v7 migration tests, mixed-ownership checkpoint migration test and runtime-lock test passed. [tests/test_upgrade.py:475](tests/test_upgrade.py#L475), [tests/test_upgrade.py:528](tests/test_upgrade.py#L528). |


### Direct reliability timelines

- **Main #24, retry and concurrency.** flaky_extract attempt 1 failed at 12:41:15. Attempt 2 ran from :16 to :19 and succeeded. Independent process_day ran from :15 to :23, overlapping the retry. Injected slow_task timeout was recorded, and report ran from :23 to :25 after its three prerequisites finished. Overall status was failed as expected. The suite separately verified a real process timeout.
- **Main #25, cancellation.** A second long_job trigger returned 409 “An execution is already active.” POST /api/stop produced a stopped run and stopped attempt.
- **Main #26, continuous controls.** The same run paused at offset 4, held at 4 while paused, advanced to 6 after unpause and stopped at 8. Browser run #2 separately persisted a stopped task after accepting seven records.
- **Main #28 → #30, abrupt restart.** Killed the temporary server tree during a 30-record continuation. The last poll showed offset 12. On restart, #28 and its attempt were marked failed/interrupted and committed progress had reached 16. New run #30 processed 22 to offset 38, exactly starting offset 8 plus 30. SQL showed 38 events and 38 distinct offsets, 1–38. This exercised an abrupt restart between polling observations.
- **Main #32, explicit replay.** An unconfirmed request returned 400. Confirmed replay archived generation 1 at 38, ran generation 2 to offset 4 and retained 42 events across generations. The repeated offsets are expected across generations and identifiable through run metadata.
- **Auto-restart and health.** The suite created an interrupted continuous run with auto_restart and observed a new run advance its checkpoint. Invalid source, silence thresholds, pause effects and concurrent named streams also passed. The independent crash check above verified finite manual recovery. [tests/test_upgrade.py:178](tests/test_upgrade.py#L178), [tests/test_upgrade.py:196](tests/test_upgrade.py#L196), [tests/test_upgrade.py:242](tests/test_upgrade.py#L242).

## 6. PostgreSQL, Kafka, and Docker Compose

| Integration | Status | Procedure, observation and limits |
| --- | --- | --- |
| PostgreSQL adapter and migration | **PASS** | Initialized disposable native PostgreSQL 18.4 on 127.0.0.1:35518 and ran test_postgres_migration_rollback_json_timestamps_and_stream_execution against miniflow_test_audit. One test passed in 21.948 s. It exercised migration/rollback, JSON and timestamps, independent concurrent streams and ELT. Committed migration reported 34 tables. Runs #1–4 (generic_ingest, stream_cyber, configured main stream, elt_cyber) succeeded. Stored offsets were stream:main 1/1 and stream:stream_cyber 4/4. Migrations 1–8 were recorded. This verifies native 18.4; the Compose PostgreSQL 16 image and its role bootstrap were not exercised. [tests/test_upgrade.py:579](tests/test_upgrade.py#L579), [docker-compose.yml:30](docker-compose.yml#L30), [Docker role initialization](docker/postgres/01-create-app-role.sql). |
| Live Kafka producer, consumer, invalid message and consumer restart | **PASS** | Started native Apache Kafka 4.1.2 in temporary single-node KRaft mode at 127.0.0.1:9143. MiniFlow used confluent-kafka 2.16.2, isolated SQLite and topic miniflow.audit. /api/kafka/start returned 202 and sample publisher reported published=3. Valid records persisted at offsets 0–2. Offset 3 went to the DLQ with “Invalid timestamp field: timestamp.” Producer/consumer offsets were 4/4, processed 3, failed 1. Restarted the consumer with the same group and published another record. It persisted offset 4 and advanced to 5/5, processed 4, failed 1. Repeated event ID SE0000001 at offsets 0 and 4 was stored twice, consistent with broker-offset deduplication. [kafka.py:157](kafka.py#L157), [kafka.py:207](kafka.py#L207). |
| Kafka commit/redelivery | **PASS** in controlled tests | Suite consumer doubles verify persistence before manual commit, valid and invalid redelivery, and replay after simulated commit failure. Live broker test covered ordinary group continuation. Live commit failure, broker crash, multi-partition rebalances and TLS/SASL were outside coverage. [tests/test_batch_streaming.py:67](tests/test_batch_streaming.py#L67), [tests/test_batch_streaming.py:134](tests/test_batch_streaming.py#L134), [tests/test_batch_streaming.py:189](tests/test_batch_streaming.py#L189). |
| Docker Compose static configuration | **PASS** | docker compose --profile kafka config --quiet succeeded with placeholder settings. Service list contained kafka and postgres. No volumes or containers were created. [docker-compose.yml](docker-compose.yml). |
| Docker host-to-container runtime | **NOT TESTED** | Docker Desktop Linux engine named pipe was unavailable. Checked-in Redpanda advertises kafka:9092 while host instructions use 127.0.0.1:19092. Broker metadata returns the advertised address. A typical Windows host cannot resolve/reach the Compose-internal endpoint even if the bootstrap socket is reachable. Static finding. Verify with host-side metadata plus publish/consume when Compose is running. [docker-compose.yml:18](docker-compose.yml#L18), [docs/KAFKA_SETUP.md:14](docs/KAFKA_SETUP.md#L14), [Apache Kafka broker configuration](https://kafka.apache.org/41/configuration/broker-configs/#brokerconfigs_advertised.listeners). |

CSV replay is an engine-managed stream task with run and attempt state. Kafka uses broker offsets and its own consumer life cycle. Kafka checkpoint keys contain topic and partition, with group stored in metadata. Broker acknowledgement and application DB commits are separate operations. Persistence plus broker-offset idempotence handles redelivery in the tested path. A distributed exactly-once guarantee was outside coverage.


## 7. Dashboard and usability

Chrome covered all 19 page sections across separate automation runs. The first script attempted an Alerts subgroup button while the Quality group was active, and timed out on the hidden button. A follow-up entered the parent group first and verified the remaining navigation. This was a test-driver error.

| Area | Status | Browser evidence and limits |
| --- | --- | --- |
| Pipelines, filters and scheduling | **PASS** for exercised flow | Saved browser_etl, started #1 and visited ETL/ELT, backfill/reprocessing and quality filters. In a separate forms database, saved a two-second schedule, observed successful scheduled sample ETL #4 and disabled it through the same form. Known invalid error_policy returned HTTP 400 and appeared inline. An invented key silently started a run (F4). |
| Execution History and Task Logs | **PASS** | Empty history displayed “No runs match these filters.” The #1 graph and load details matched SQLite. Rerun created a successful sample ELT run #3 in the forms database. Downloaded miniflow-task-logs.csv with header timestamp,run_id,task_name,level,message. API tests verify keyset pagination and export. [tests/test_server.py:45](tests/test_server.py#L45), [tests/test_server.py:193](tests/test_server.py#L193). |
| CSV Replay and Kafka | **PASS** for exercised controls | Clicked Start, Pause, Unpause and Stop, received 202/200 and verified health/paused states. The Kafka Start button was disabled in the browser's disabled configuration. Real broker actions used HTTP. |
| Monitoring and Overview | **PASS** | Monitoring included browser_etl. An intentionally delayed Dashboard response showed loading then the empty datasets message. An injected HTTP 503 on Monitoring appeared in the clock/status area. |
| Data import and Batch | **PARTIAL** | Uploaded audit.csv, saved its mapping and identity key, and ran ingestion (201/200/202). The two stored scores were 21.0 and 56.0. Launch workflow ran sample ELT with 50 output rows. Batch listed backfill_selective but sent empty params and failed with 400 “Missing parameter: days.” The Pipelines page can supply days. [index.html:150](index.html#L150), [index.html:969](index.html#L969). |
| Quality, Quarantine, Lineage and Contracts | **PASS** for rendering / **PARTIAL** for management | Quality showed 88.64 and Quarantine displayed open rows. Lineage and Contracts loaded. No visible contract-authoring or quarantine-resolution controls. The engine has explicit contract validation, while ordinary tasks do not automatically use it. [index.html:181](index.html#L181), [engine.py:1208](engine.py#L1208). |
| Alerts, Playbooks, Blocked IPs, Tickets, Audit, Registry | **PASS** for navigation | Each opened. HTTP tests covered feed, alert selection, graph and playbook stop/resume automation. The browser tests did not click every alert/playbook action or exercise REST/SQL connection forms and account administration. [tests/test_server.py:67](tests/test_server.py#L67), [tests/test_server.py:128](tests/test_server.py#L128). |
| Browser diagnostics | **PARTIAL** | Zero uncaught JS exceptions during the exercised runs. The favicon returned 404 with a resource error. Deliberate HTTP 400/503 cases displayed messages. Desktop Chromium only. Mobile, screen readers and other engines were not tested. |

- [Execution history graph and selected task](audit-evidence/execution-graph.png)
- [Live CSV replay](audit-evidence/csv-replay.png)
- [Computed data-quality results](audit-evidence/data-quality.png)

## 8. Database and implementation boundaries

| Topic | Verified behavior and consequence |
| --- | --- |
| Schema history and durability | SQLite recorded migrations 1–8 and PRAGMA integrity_check=ok after restart. Run, task, attempt, log, event, registry and workflow-version tables are in the active executor path. Template and schedule records survive restart. |
| Batch identities | Both cyber destinations upsert by (ts, src_ip, dst_ip) and preserved 100 rows after repeat. Raw ELT commits before clean ELT. Shared tables accumulate rows across source datasets, so output metrics can include previous inputs. Sample outputs are intentionally per-run datasets. |
| CSV and Kafka identities | CSV writes events, alerts and checkpoint in one transaction. Same-generation offsets were unique and complete in the crash test. Replay resets preserve past events. Join to runs.stream_generation via run_id to recover an event's generation. Kafka events have a unique topic/partition/offset coordinate and a separate DLQ path. [schema/sqlite.sql:36](schema/sqlite.sql#L36), [schema/005_kafka_events.sqlite.sql](schema/005_kafka_events.sqlite.sql). |
| Generic transactions | Batch writes can commit before a later reject or source error. The watermark advances only at successful finalization. An interrupted run can leave committed rows with an older watermark. Identity upserts support safe rereads in the tested cases. |
| Workers and pools | The real local executor uses bounded semaphores from Python definitions and runtime API changes. Worker registration/heartbeat store idle metadata; the executor does not register its subprocesses or populate pool_allocations. Persisted pool rows can remain visible across restart while Engine rebuilds semaphores from Python definitions. No distributed executor or reassignment is wired. [engine.py:108](engine.py#L108), [engine.py:700](engine.py#L700), [engine.py:1318](engine.py#L1318). |
| Operational scaffolding | Users/sessions have API role gates; workspace scoping is incomplete. Contract versioning and explicit validation exist; automatic per-task enforcement, profiling orchestration and drift detection are unwired. Config declares retention_runs, stream_events_per_second and log_level; runtime uses no automatic run retention, stream run defaults and INFO rotating logs. |
| Simulation and hardcoding | SOAR reputation, blocking, isolation and notification actions create simulated local records. Alert routing uses fixed keywords. Resilience, long-job and corruption inputs are deliberate fixtures. The output graph, timing, ticket, event and audit entries are real. Tested dashboard counts came from stored rows. |

## 9. Comparison with Apache Airflow

| Concept | MiniFlow | Airflow |
| --- | --- | --- |
| DAGs | Trusted Python dataclasses and fixed UI template catalog, with graph metadata saved in SQL. | DAG processor parses Python DAGs. Operators/providers and DAG bundles support execution and distribution. |
| Task lifecycle | SQL runs, attempts, retries and trigger rules. Local threads supervise spawned processes. | Scheduler, configurable executor, metadata DB and API/UI responsibilities are distinct. Deployment can use local or distributed executors. |
| Schedules and backfill | Interval/cron polling, slot claims and active-run gates. Backfill is implemented as specific data workflows. | Logical dates, data intervals, timetables and general catchup/backfill semantics. |
| Pools, data and recovery | In-process semaphores, small JSON XCom-like values, batch rerun and stream checkpoint resume. | Task-instance pools, XComs, task-instance retries/clearing and execution-oriented DAG bundles. |
| Streaming | Paced CSV DAG and separate Kafka consumer. | Workflow orchestration can trigger or schedule external data pipelines; streaming data-plane operation is a separate integration. |

[Airflow architecture](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/overview.html) · [Airflow DAG runs and catchup](https://airflow.apache.org/docs/apache-airflow/stable/core-concepts/dag-run.html) · [Airflow pools](https://airflow.apache.org/docs/apache-airflow/stable/administration-and-deployment/pools.html)


## 10. Ranked findings and prioritized fixes

No CRITICAL issue was established in the audited local academic scope. Severity reflects functional and demonstration impact. Static risks are labeled.

| Finding | Evidence | Prioritized action and affected files |
| --- | --- | --- |
| F1 **HIGH** · Compose advertises a container-only Kafka endpoint | Static mismatch between host bootstrap 127.0.0.1:19092 and advertised kafka:9092. Native broker passed using a host-reachable advertised endpoint. | Add separate internal and external listeners. Test metadata, publish and consume from the host before presenting Compose Kafka. docker-compose.yml:18, docs/KAFKA_SETUP.md:14. |
| F2 **HIGH** · DAG authoring depends on fixed templates | Template creation passed. Dependency override returned HTTP 400. High impact if structural authoring is graded. | Demonstrate trusted Python authoring and clarify UI scope. If the rubric requires UI authoring, introduce a versioned graph schema over vetted task types and reuse DAG validation. engine.py:212, pipelines.py:896, server.py:757, index.html:114. |
| F3 **HIGH** · ELT raw and clean outputs can diverge | Failure fixture committed SCTP in raw and retained TCP in clean after transform_sql failed. | Stage inputs by run and atomically publish a clean version or publication pointer. Expose source/run ownership. pipelines.py:381, schema/sqlite.sql:60. |
| F4 **MEDIUM** · Unknown runtime parameters are silently accepted | Browser entered invented_option and started a real run. A known invalid error_policy returned 400. | Reject unknown keys with explicit exceptions for internal parameters where needed. Surface the invalid keys in the run form. engine.py:434, index.html:857. |
| F5 **MEDIUM** · Cyber quarantine docs overstate dashboard effects | Cyber rejects went to record_errors, leaving no quarantine-table rows. Sample quality created true Quarantine entries. | Document cyber rejects as per-run errors or implement explicit quarantine persistence and link it to a dataset. Use sample_data_quality in the demo. pipelines.py:248, quality/__init__.py:210, README.md:59, docs/BATCH_PROCESSING.md:20. |
| F6 **MEDIUM** · Batch page offers jobs it cannot parameterize | Browser Start batch failed for backfill_selective with “Missing parameter: days.” generic_ingest scheduling also rejected missing dataset_id. | Share the general Pipelines parameter form or route to it. Show input requirements before submitting a run or schedule. index.html:969, server.py:826, engine.py:496. |
| F7 **MEDIUM** · Worker/pool metadata and Admin docs disagree with runtime | No executor writes to pool_allocations. Persisted API pool capacities do not rebuild the pool at startup. README lists pools/workers/users/workspaces under Admin, while UI has Audit log, Task logs and Registry. | Align docs to API-only features and either reconcile persisted pools and worker state with execution or label the metadata indicators. engine.py:108, engine.py:1318, index.html:61, README.md:63. |
| F8 **MEDIUM** · Schedule slot claim and run insertion are separate | Static risk. Claim commits before trigger starts its transaction. A family-level cap or a crash in that window can consume a slot without a run. | Atomically claim and insert a run, or persist a recoverable slot state with a skip reason. engine.py:582, engine.py:611, engine.py:620. |
| F9 **MEDIUM** · Streaming counters need scope labels | CSV loops and repeats payloads under new offsets. Explicit replay retains earlier generations. Dashboard Accepted is generation-wide; Kafka history is service-level. | Expose per-run counts and generation/start offset. Label cyclic replay and external Kafka life cycle. streaming.py:79, engine.py:1103, index.html:897. |
| F10 **LOW** · KPI denominators and timing precision vary | Overview success rate uses terminal success/failure counts, while Monitoring divides by all runs including stopped/active. Duration truncates to seconds. | Show the denominator and window explicitly or share a definition. Preserve higher precision if it matters for evaluation. engine.py:1281, engine.py:1537, engine.py:1735. |
| F11 **LOW** · Documentation drift and favicon error | README describes no per-schedule timezone, while API accepts IANA zones. Workflow docs describe a missing version as an error, while API returns a graph warning and recorded tasks. Browser favicon returned 404. | Align docs and add an icon or explicit no-icon response. README.md:84, docs/WORKFLOW_ENGINE.md:7, engine.py:496, engine.py:1685, index.html. |


## 11. Reproduce on disposable local state

From the checkout root, use a dedicated PowerShell session to isolate environment settings. Replace 18090 if the port is already in use.

~~~powershell
$python = (Resolve-Path .\.venv\Scripts\python.exe).Path
& $python -B tools\run_tests.py
$auditRoot = Join-Path ([System.IO.Path]::GetTempPath()) ("miniflow-demo-" + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $auditRoot | Out-Null
$env:PROJECT_DIR = $auditRoot
$env:DATA_UPLOAD_DIR = Join-Path $auditRoot 'uploads'
$env:MINIFLOW_LOG_DIR = Join-Path $auditRoot 'logs'
$env:DATASET_PATH = (Resolve-Path .\data\raw\cybersecurity_attacks.csv).Path
$basePath = $auditRoot.Replace('\','/')
$env:DATABASE_URL = "sqlite:///$basePath/main.db"
$env:WAREHOUSE_DATABASE_URL = "sqlite:///$basePath/warehouse.db"
$env:ASSETS_DATABASE_URL = "sqlite:///$basePath/assets.db"
$env:SOAR_HOST = '127.0.0.1'
$env:SOAR_PORT = '18090'
$env:MINIFLOW_KAFKA_ENABLED = '0'
& $python -B run.py
~~~

In another shell, run the HTTP checks. Wait until each related run is terminal before the next trigger.

~~~powershell
$api = 'http://127.0.0.1:18090'
function Send-MiniFlow($path, $body) {
    Invoke-RestMethod -Method Post -Uri ($api + $path) -ContentType 'application/json' -Body ($body | ConvertTo-Json -Depth 12 -Compress)
}
Send-MiniFlow '/api/pipelines' @{
    name='audit_etl'; template='etl_cyber'
    params=@{error_policy='continue'}
    tasks=@{load=@{retries=1; timeout=12; priority=4}}
}
$batch = Send-MiniFlow '/api/trigger' @{pipeline='audit_etl'}
Invoke-RestMethod "$api/api/run/$($batch.run_id)"
# After manual completion, enable and wait for an automatic run.
Send-MiniFlow '/api/schedule' @{pipeline='audit_etl'; enabled=$true; every_s=5; cron=''}
Invoke-RestMethod "$api/api/runs?limit=10"
Send-MiniFlow '/api/schedule' @{pipeline='audit_etl'; enabled=$false}
# For cron, use '* * * * *' and inspect the UTC minute slot.
$quality = Send-MiniFlow '/api/sample-data/run' @{mode='quality'}
$replay = Send-MiniFlow '/api/streams/start' @{pipeline='stream_cyber'; params=@{interval=0.3; batch_size=2}}
Invoke-RestMethod "$api/api/streams?pipeline=stream_cyber"
# Wait for running and an advancing offset before pausing.
Send-MiniFlow '/api/streams/pause' @{pipeline='stream_cyber'}
Send-MiniFlow '/api/streams/resume' @{pipeline='stream_cyber'}
Send-MiniFlow '/api/streams/stop' @{pipeline='stream_cyber'}
~~~

Run these SQL checks against the isolated main DB unless marked warehouse. Use the actual run ID in place of 1.

~~~sql
SELECT id,pipeline,status,trigger,started,ended,workflow_version,start_offset,stream_generation
FROM runs ORDER BY id;
SELECT task,status,attempt,started,ended,metrics FROM task_runs WHERE run_id=1 ORDER BY id;
SELECT task,attempt,status,started,ended,error FROM task_attempts WHERE run_id=1 ORDER BY id;
SELECT name,template,defaults,task_options FROM pipeline_configs;
SELECT s.pipeline,s.enabled,s.last_run,c.cron,c.last_slot
FROM schedules s JOIN schedule_config c ON c.pipeline=s.pipeline;
SELECT COUNT(*),SUM(is_high_severity),MIN(hour),MAX(hour) FROM clean_attacks; -- warehouse
SELECT COUNT(*),SUM(is_high_severity),MIN(hour),MAX(hour) FROM clean_attacks_elt;
SELECT run_id,COUNT(*) AS rejected FROM record_errors GROUP BY run_id;
SELECT run_id,COUNT(*) AS quarantined FROM quarantine GROUP BY run_id;
SELECT * FROM incremental_watermarks;
SELECT key,generation,producer_offset,consumer_offset FROM stream_progress;
SELECT COUNT(*) AS events,COUNT(DISTINCT e.source_offset) AS unique_offsets,
       MIN(e.source_offset),MAX(e.source_offset)
FROM stream_events e JOIN runs r ON r.id=e.run_id
WHERE e.stream_key='stream:stream_cyber' AND r.stream_generation=1;
SELECT topic,partition_id,source_offset,event_id FROM kafka_events ORDER BY source_offset;
PRAGMA integrity_check;
~~~

For the ELT publication failure, point the temporary server at a copy of the CSV, execute ELT once, change the first row's Protocol from TCP to SCTP, and send POST /api/chaos with pipeline=elt_cyber, task=transform_sql, fail_once=true. Run ELT again and compare both databases for that identity. Reboot the isolated engine to discard its chaos setting. For crash recovery, start a finite 30-record stream, wait for several committed records, terminate only its temporary server and child processes, restart against the same paths, inspect failed/interrupted status and POST /api/runs/resume with its ID. For the native PostgreSQL integration, set MINIFLOW_TEST_POSTGRES_URL to a new disposable miniflow_test_* database and run the harness with -k test_postgres_migration_rollback_json_timestamps_and_stream_execution. For a native Kafka rerun, follow the Kafka quick start using a dedicated loopback listener and controller, isolated topic/group and storage. Use the app sample publisher, then publish the invalid JSONL fixture under the timestamp quality rule and inspect kafka_events, kafka_dlq and stream_progress. [PostgreSQL test configuration](docs/TESTING.md) · [Kafka setup](docs/KAFKA_SETUP.md) · [Apache Kafka quick start](https://kafka.apache.org/41/getting-started/quickstart/).

## 12. Recommended demonstration and final answers

1. Start a disposable SQLite server on bundled synthetic data. Save a named ETL template with a timeout override, and show where trusted Python defines dependencies and registers a new graph.
2. Trigger ETL and ELT. Show the versioned graph, attempts, task logs and 100 rows in each destination. Enable an interval, observe an actual schedule-triggered run and disable it.
3. Launch sample_data_quality and show 88 examined, 78 accepted and 10 quarantined. Run the incremental sample twice and show 20 stored rows, zero new rows on the second execution and the recorded watermark.
4. Start CSV Replay and observe progress, pause, unpause and stop. For recovery, use the rehearsed isolated restart and show the linked old/new runs and checkpoint evidence. A native Kafka demonstration can independently show produce, consume, DLQ and restart behavior.
5. For failure handling, use a controlled retry or ETL fail-fast case to show that attempts and downstream outcomes are persisted. Keep simulated SOAR effects labeled as simulations.

**Genuine orchestration?** Yes. Dependency-aware task processes, schedules, attempts, cancellation and durable recovery were observed.

**Seven mandatory requirements?** Graph visualization, manual triggering, automatic scheduling, task monitoring, batch processing and streaming pass in the tested scope. DAG creation is partial if users must author arbitrary graphs. An engine-managed Kafka DAG would be additional work if the rubric demands it.

**Can users create new DAG structures?** Trusted Python authors can. Through the app UI/API, a user creates a named template instance and changes only supported defaults, retries, timeout and priority.

**Are batch and streaming genuine?** Yes. Batch writes transformed SQL output, CSV replay maintains transactional application checkpoints, and the native Kafka test exercised real broker messages, invalid-message isolation and group continuation.

**What is ready for a live demo?** SQLite template registration, manual ETL/ELT, graph and logs, interval scheduling, basic cron, sample quality/quarantine, incremental ingestion and CSV replay. Native PostgreSQL 18.4 and Kafka passed their targeted integration checks.

**What should be fixed before presenting?** Align DAG-authoring claims with the rubric. Use the sample workflow for actual quarantine. Correct the advertised listener and verify host metadata before a Compose Kafka demo. Reject unknown run parameters and document the ELT publication boundary before describing those paths as robust for arbitrary inputs.

