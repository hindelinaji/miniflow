# Data quality and quarantine

## Supported checks

`quality.validate_record_errors` is shared by generic ingestion, sample ETL/ELT,
and streaming validation. A quality specification may contain:

```json
{
  "fields": ["email", "quantity", "order_date", "event_time", "severity",
    "unit_price", "status"],
  "required": ["email", "quantity", "order_date", "event_time", "severity",
    "unit_price", "status"],
  "types": {"quantity": "integer"},
  "formats": {
    "email": "email",
    "order_date": "date",
    "event_time": "timestamp",
    "severity": "severity"
  },
  "allowed": {"status": ["open", "closed"]},
  "constraints": {
    "quantity": {"gt": 0},
    "unit_price": {"gte": 0},
    "email": {"max_length": 254}
  }
}
```

- `fields` rejects unexpected columns.
- `required` rejects missing or blank values.
- `types` supports `str`, `integer`, `number`, `boolean`, `timestamp`, and
  `object`. CSV numeric strings are accepted when they match the requested
  numeric type.
- `formats` supports `email`, ISO `date`, ISO `timestamp`, and `severity`
  (`low`, `medium`, `high`, `critical`, `info`, `informational`).
- `allowed` checks membership in a supplied list.
- `constraints` supports `gt`, `gte`, `lt`, `lte`, `min_length`, and
  `max_length`.

The reusable batch helper `quality.validate_records` additionally accepts
`unique_by` business-key columns and `references` maps for relational
integrity. The bundled customer/order/product workflows use these checks for
unique customer, order, and product IDs and for customer/product references.

## Persistence and scoring

With the generic ingestion policy `continue`, rejected rows are persisted in
`record_errors` and `quarantine` with the original payload, source row number,
and explicit validation messages. Batch sample workflows persist the same
details. The Data quality page displays actual persisted score/details;
Quarantine displays the rejected record and its reasons.

The score is `accepted / processed * 100`, rounded to two decimal places. A
zero-row run has no score; there is no configured constant score. The current
quality sample workflow processes 88 fixture rows, accepts 78, rejects 10, and
records a measured score of 88.64%.

## Run the sample quality workflow

Start MiniFlow from the repository root, open **Data import**, choose **Data
quality + quarantine**, and select **Launch workflow**. The workflow engine
persists the run, checks, quarantine, and lineage. Review the result in
**Execution history**, **Data quality**, **Quarantine**, and **Lineage**.

The equivalent local API request is:

```powershell
$body = '{"mode":"quality"}'
$run = Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8090/api/sample-data/run -ContentType 'application/json' -Body $body
$run
Invoke-RestMethod http://127.0.0.1:8090/api/quality
Invoke-RestMethod http://127.0.0.1:8090/api/quarantine
```

For generic CSV/JSON ingestion, register the dataset first, set the requested
quality specification in the Data import form, choose **Quarantine and
continue**, and launch ingestion. A failing run or any rejected record does
not advance an incremental watermark.

Focused checks:

```powershell
python -B tools\run_tests.py -k test_generic_ingestion
python -B tools\run_tests.py -k test_engine_sample_workflows
```

The first command covers field formats, constraints, quarantine persistence,
calculated scores, initial/changed/duplicate incremental loads, and failure
without watermark advancement. The Engine test verifies outputs, 10 sample
rejections, score 88.64%, and lineage.
