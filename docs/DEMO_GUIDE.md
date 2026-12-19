# MiniFlow data engineering demos

## Start the application

From the repository root:

```powershell
python -B run.py
```

Open `http://127.0.0.1:8090`, then choose **Data import**. The sample selector
shows the registered sample ID, source row count, and format. The input and
output catalog is persisted in the configured MiniFlow database; outputs are
not written to `data/output/` unless explicitly exported.

## Sample workflow UI

1. Select the input dataset and a processing mode.
2. Select **Add selected input to catalog** when you need an input dataset
   registered for generic ingestion.
3. Select **Launch workflow**. MiniFlow returns a run ID and opens execution
   history, where status, task logs, metrics, and output are shown.
4. Return to Data import to view workflow output rows/schema and open an output
   dataset. Use **Data quality**, **Quarantine**, and **Lineage** for persisted
   validation outcomes and real data lineage.

JSONL is for streaming/Kafka and is not accepted by generic dataset import.

## Engine/API examples

These requests launch the same workflow engine pipelines as the UI:

```powershell
$base = 'http://127.0.0.1:8090/api/sample-data/run'

$etl = Invoke-RestMethod -Method Post -Uri $base -ContentType 'application/json' -Body '{"mode":"customers_orders_etl"}'
$elt = Invoke-RestMethod -Method Post -Uri $base -ContentType 'application/json' -Body '{"mode":"products_orders_elt"}'
$quality = Invoke-RestMethod -Method Post -Uri $base -ContentType 'application/json' -Body '{"mode":"quality"}'
$incremental = Invoke-RestMethod -Method Post -Uri $base -ContentType 'application/json' -Body '{"mode":"incremental","sample_id":"incremental_events","incremental_field":"updated_at"}'
$replay = Invoke-RestMethod -Method Post -Uri $base -ContentType 'application/json' -Body '{"mode":"csv_replay","limit":20,"batch_size":2,"interval":0.05}'

$etl; $elt; $quality; $incremental; $replay
```

Expected behavior with the checked-in fixtures:

- Customer/order ETL joins 50 orders to customers and persists a 50-row output.
- Products/order ELT stages raw products and orders, performs a SQL join, and
  persists a 50-row output.
- Quality validates 88 records, accepts 78, quarantines 10, and calculates
  88.64% from those counts.
- First incremental ingestion processes 20 rows; an unchanged rerun processes
  zero rows. The watermark advances only after successful persistence.
- CSV Replay processes up to the requested 20 rows from the compatibility CSV
  and persists stream checkpoints/events through the existing runner.

Inspect results in the UI or with:

```powershell
Invoke-RestMethod http://127.0.0.1:8090/api/datasets
Invoke-RestMethod http://127.0.0.1:8090/api/quality
Invoke-RestMethod http://127.0.0.1:8090/api/quarantine
Invoke-RestMethod http://127.0.0.1:8090/api/lineage
```

Use the `run_id` returned by a launch to inspect the corresponding entry in
**Execution history**. Output datasets can be opened from the output table;
the API accepts their URL-encoded IDs.

## Kafka (optional)

Kafka publishing/consumption is only supported when a Kafka-compatible broker
and optional client library are installed and reachable. No broker integration
is claimed by this report.

```powershell
docker compose --profile kafka up -d --wait kafka
$env:MINIFLOW_KAFKA_ENABLED = '1'
$env:MINIFLOW_KAFKA_BROKERS = 'localhost:19092'
python -B tools\publish_sample_events.py --limit 10
```

Configure the consumer with the same broker, topic, and consumer group, then
start it from **Kafka** management. Check `kafka_dlq` and consumer status only
after testing against a real broker. Docker/broker availability is a
precondition, not an assumed result.

## Reproducible checks

```powershell
python -B tools\run_tests.py -k test_sample_data
python -B tools\run_tests.py -k test_generic_ingestion
python -B tools\run_tests.py -k test_sample_catalog_import_and_engine_demo_api
python -B tools\run_tests.py
```

The test runner uses temporary SQLite databases. The PostgreSQL migration test
requires a disposable database named `miniflow_test_*`; see
[TESTING.md](./TESTING.md). Use `python -B tools\generate_sample_data.py
--help` to see dataset count/seed options. Regeneration refuses to overwrite
existing generated files unless `--force` is passed.
