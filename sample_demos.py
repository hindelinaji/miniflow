"""Engine tasks and safe local catalog helpers for the bundled sample datasets."""

import json
from pathlib import Path

import connectors
import db as database
import generic_data
from quality import validate_records


SAMPLE_ROOT = Path(__file__).resolve().parent / "data"
SAMPLE_FILES = {
    "customers": ("raw/customers.csv", "csv", ["customer_id"]),
    "orders": ("raw/orders.csv", "csv", ["order_id"]),
    "products": ("raw/products.json", "json", ["product_id"]),
    "cyber_events": ("raw/cyber_events.csv", "csv", ["event_id"]),
    "cybersecurity_attacks": ("raw/cybersecurity_attacks.csv", "csv", []),
    "incremental_events": ("raw/incremental_events.csv", "csv", ["record_id"]),
    "streaming_events": ("streaming/streaming_events.jsonl", "jsonl", ["event_id"]),
    "customers_missing_email": (
        "raw/quality_scenarios/customers_missing_email.csv", "csv", []),
    "customers_invalid_email": (
        "raw/quality_scenarios/customers_invalid_email.csv", "csv", []),
    "customers_invalid_date": (
        "raw/quality_scenarios/customers_invalid_date.csv", "csv", []),
    "customers_duplicate": (
        "raw/quality_scenarios/customers_duplicate.csv", "csv", []),
    "orders_invalid_quantity": (
        "raw/quality_scenarios/orders_invalid_quantity.csv", "csv", []),
    "orders_negative_quantity": (
        "raw/quality_scenarios/orders_negative_quantity.csv", "csv", []),
    "orders_invalid_date": (
        "raw/quality_scenarios/orders_invalid_date.csv", "csv", []),
    "orders_unknown_customer": (
        "raw/quality_scenarios/orders_unknown_customer.csv", "csv", []),
    "products_schema_inconsistent": (
        "raw/quality_scenarios/products_schema_inconsistent.json", "json", []),
}

CUSTOMER_FIELDS = [
    "customer_id", "first_name", "last_name", "email", "city", "country",
    "registration_date", "status",
]
ORDER_FIELDS = [
    "order_id", "customer_id", "order_date", "product_id", "quantity",
    "unit_price", "total_amount", "status",
]
PRODUCT_FIELDS = [
    "product_id", "product_name", "category", "unit_price", "stock_quantity",
]
SEVERITY_VALUES = ["low", "medium", "high", "critical", "info", "informational"]

CUSTOMER_QUALITY = {
    "fields": CUSTOMER_FIELDS,
    "required": CUSTOMER_FIELDS,
    "types": {field: "str" for field in CUSTOMER_FIELDS},
    "formats": {"email": "email", "registration_date": "date"},
    "allowed": {"status": ["active", "inactive"]},
}
ORDER_QUALITY = {
    "fields": ORDER_FIELDS,
    "required": ORDER_FIELDS,
    "types": {
        "order_id": "str", "customer_id": "str", "order_date": "str",
        "product_id": "str", "quantity": "integer", "unit_price": "number",
        "total_amount": "number", "status": "str",
    },
    "formats": {"order_date": "date"},
    "allowed": {"status": ["completed", "processing", "shipped"]},
    "constraints": {"quantity": {"gt": 0}, "unit_price": {"gte": 0},
                    "total_amount": {"gte": 0}},
}
PRODUCT_QUALITY = {
    "fields": PRODUCT_FIELDS,
    "required": PRODUCT_FIELDS,
    "types": {"product_id": "str", "product_name": "str", "category": "str",
              "unit_price": "number", "stock_quantity": "integer"},
    "constraints": {"unit_price": {"gte": 0}, "stock_quantity": {"gte": 0}},
}


def sample_path(sample_id):
    try:
        relative, _format, _keys = SAMPLE_FILES[sample_id]
    except KeyError as exc:
        raise ValueError(f"Unknown sample dataset: {sample_id}") from exc
    path = (SAMPLE_ROOT / relative).resolve()
    if not path.is_relative_to(SAMPLE_ROOT.resolve()) or not path.is_file():
        raise FileNotFoundError(f"Sample dataset is unavailable: {sample_id}")
    return path


def _read_records(sample_id):
    path = sample_path(sample_id)
    _relative, file_format, _keys = SAMPLE_FILES[sample_id]
    if file_format == "jsonl":
        with path.open(encoding="utf-8") as handle:
            return [json.loads(line) for line in handle if line.strip()]
    return list(connectors.iter_file_records(path, file_format))


def sample_catalog():
    catalog = []
    for sample_id, (relative, file_format, keys) in SAMPLE_FILES.items():
        path = sample_path(sample_id)
        if file_format == "jsonl":
            records = _read_records(sample_id)
            columns = list(records[0]) if records else []
            count = len(records)
        else:
            columns, _preview = connectors.preview_records(
                path=path, file_format=file_format, limit=1)
            count = sum(1 for _ in connectors.iter_file_records(path, file_format))
        catalog.append({
            "sample_id": sample_id, "file": relative, "format": file_format,
            "row_count": count, "columns": columns, "key_columns": keys,
            "importable": file_format in {"csv", "json"},
        })
    return catalog


def ensure_sample_dataset(sample_id):
    if sample_id not in SAMPLE_FILES:
        raise ValueError(f"Unknown sample dataset: {sample_id}")
    relative, file_format, key_columns = SAMPLE_FILES[sample_id]
    if file_format == "jsonl":
        raise ValueError("JSONL samples are not supported by generic dataset ingestion")
    path = sample_path(sample_id)
    dataset = database.fetch_one(
        "SELECT * FROM datasets WHERE source_kind='sample' AND source_uri=?",
        (sample_id,))
    if dataset:
        return generic_data.get_dataset(dataset["id"])
    headers, _preview = connectors.preview_records(
        path=path, file_format=file_format, limit=20)
    dataset = generic_data._insert_dataset(
        f"Sample: {Path(relative).name}", file_format, "sample", sample_id, headers)
    mappings = {
        "customers": {"timestamp": "registration_date", "source": "customer_id",
                      "category": "status", "score": None},
        "orders": {"timestamp": "order_date", "source": "customer_id",
                   "category": "status", "score": "total_amount"},
        "products": {"timestamp": None, "source": "product_id",
                     "category": "category", "score": "unit_price"},
        "incremental_events": {"timestamp": "updated_at", "source": "record_id",
                               "category": None, "score": "value"},
        "cyber_events": {"timestamp": "timestamp", "source": "source_ip",
                         "category": "event_type", "score": None},
    }
    mapping = mappings.get(sample_id, {key: None for key in generic_data.MAPPING_FIELDS})
    return generic_data.save_mapping(dataset["id"], mapping, key_columns)


def _quality_summary(run_id, task, processed, rejected, by_source=None):
    accepted = processed - rejected
    score = round(100 * accepted / processed, 2) if processed else None
    details = {
        "processed": processed, "accepted": accepted, "rejected": rejected,
        "quality_score": score, "by_source": by_source or {},
    }
    with database.transaction(immediate=True) as con:
        con.execute(
            "DELETE FROM data_quality WHERE run_id=? AND task=? AND check_name='record_quality'",
            (run_id, task))
        con.execute(
            "INSERT INTO data_quality(ts,run_id,task,check_name,status,metric,threshold,details)"
            " VALUES (?,?,?,?,?,?,?,?)",
            (database.utc_now(), run_id, task,
             "record_quality", "success" if not rejected else "warning",
             score, 100, json.dumps(details, allow_nan=False)))
    return score


def _quarantine_rejections(ctx, rejected):
    if not rejected:
        return
    dataset_ids = {
        key: ensure_sample_dataset(key)["id"]
        for key in {issue["source_key"] for issue in rejected}
    }
    with database.transaction(immediate=True) as con:
        for item in rejected:
            key, row_number = item["source_key"], item["row_number"]
            errors = item["errors"]
            original = json.dumps(item["record"], ensure_ascii=False, allow_nan=False)
            errors_json = json.dumps(errors, ensure_ascii=False, allow_nan=False)
            con.execute(
                "INSERT INTO quarantine(dataset_id,run_id,row_number,original_record,"
                "validation_errors,resolution_status,created_at) VALUES (?,?,?,?,?,?,?)",
                (dataset_ids[key], ctx["run_id"], row_number, original,
                 errors_json, "open", database.utc_now()))
            con.execute(
                "INSERT INTO record_errors(run_id,task,dataset_id,row_number,error,payload,created_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (ctx["run_id"], ctx["task"], dataset_ids[key], row_number,
                 "; ".join(errors), original, database.utc_now()))


def _store_output(ctx, name, headers, records, key_columns):
    dataset_id = f"sample-output:{ctx['run_id']}:{name}"
    now = database.utc_now()
    json_param = "?::jsonb" if database.is_postgres() else "?"
    with database.transaction(immediate=True) as con:
        database.lock_key(con, f"miniflow:dataset:{dataset_id}")
        con.execute(
            "INSERT INTO datasets(id,name,format,source_kind,source_uri,headers,mapping,status,"
            "row_count,created_at,key_columns) VALUES (?,?,?,?,?,"
            f"{json_param},{json_param},'ready',?,?,?) "
            "ON CONFLICT(id) DO UPDATE SET headers=excluded.headers,status='ready',"
            "row_count=excluded.row_count,key_columns=excluded.key_columns",
            (dataset_id, name, "json", "workflow", f"run:{ctx['run_id']}",
             connectors.encode_json(headers), connectors.encode_json({}),
             len(records), now, connectors.encode_json(key_columns)))
        con.execute("DELETE FROM dataset_events WHERE dataset_id=?", (dataset_id,))
        for row_number, record in enumerate(records, start=1):
            payload = connectors.encode_json(record)
            fingerprint = generic_data._fingerprint(record, key_columns) if key_columns else None
            con.execute(
                "INSERT INTO dataset_events(dataset_id,row_number,payload,created_at,fingerprint)"
                " VALUES (?,?,?,?,?)",
                (dataset_id, row_number, payload, now, fingerprint))
    return dataset_id


def _record_lineage(ctx, source_id, target_id, operation):
    with database.transaction() as con:
        con.execute(
            "INSERT INTO lineage(run_id,task,source,target,operation,ts) VALUES (?,?,?,?,?,?)",
            (ctx["run_id"], ctx["task"], source_id, target_id, operation,
             database.utc_now()))


def _valid_dataset(sample_id, quality, unique_by, references=None):
    dataset = ensure_sample_dataset(sample_id)
    records = _read_records(sample_id)
    accepted, rejected = validate_records(
        records, quality, unique_by=unique_by, references=references)
    return dataset, records, accepted, rejected


def run_customers_orders_etl(ctx):
    customer_ds, customer_rows, customers, bad_customers = _valid_dataset(
        "customers", CUSTOMER_QUALITY, ["customer_id"])
    product_ds, product_rows, products, bad_products = _valid_dataset(
        "products", PRODUCT_QUALITY, ["product_id"])
    customer_ids = {row["customer_id"] for row in customers}
    product_ids = {row["product_id"] for row in products}
    order_ds, order_rows, orders, bad_orders = _valid_dataset(
        "orders", ORDER_QUALITY, ["order_id"],
        {"customer_id": customer_ids, "product_id": product_ids})
    rejected = []
    for key, issues in (
            ("customers", bad_customers), ("products", bad_products),
            ("orders", bad_orders)):
        rejected.extend({**issue, "source_key": key} for issue in issues)
    _quarantine_rejections(ctx, rejected)
    customer_index = {row["customer_id"]: row for row in customers}
    joined = [{
        **order,
        "customer_first_name": customer_index[order["customer_id"]]["first_name"],
        "customer_last_name": customer_index[order["customer_id"]]["last_name"],
        "customer_email": customer_index[order["customer_id"]]["email"],
    } for order in orders]
    headers = [*ORDER_FIELDS, "customer_first_name", "customer_last_name", "customer_email"]
    output_id = _store_output(ctx, "Customers and Orders ETL", headers, joined, ["order_id"])
    for source in (customer_ds, product_ds, order_ds):
        _record_lineage(ctx, f"dataset:{source['id']}", f"dataset:{output_id}", "python_join")
    processed = len(customer_rows) + len(product_rows) + len(order_rows)
    score = _quality_summary(ctx["run_id"], ctx["task"], processed, len(rejected))
    result = {
        "processed": processed, "successful": len(joined), "failed": len(rejected),
        "output_rows": len(joined), "quality_score": score, "output_dataset_id": output_id,
    }
    ctx["log"](f"Sample ETL accepted {len(joined)} joined orders; rejected {len(rejected)} rows")
    return result


def run_products_orders_elt_load(ctx):
    product_ds = ensure_sample_dataset("products")
    order_ds = ensure_sample_dataset("orders")
    products, orders = _read_records("products"), _read_records("orders")
    with database.transaction(immediate=True) as con:
        con.execute("DELETE FROM sample_demo_stage WHERE run_id=?", (ctx["run_id"],))
        json_param = "?::jsonb" if database.is_postgres() else "?"
        for dataset, records in ((product_ds, products), (order_ds, orders)):
            for row_number, record in enumerate(records, start=1):
                con.execute(
                    "INSERT INTO sample_demo_stage(run_id,dataset_id,row_number,payload)"
                    f" VALUES (?,?,?,{json_param})",
                    (ctx["run_id"], dataset["id"], row_number,
                     connectors.encode_json(record)))
    ctx["log"](f"Loaded {len(products)} raw products and {len(orders)} raw orders")
    return {"products_loaded": len(products), "orders_loaded": len(orders)}


def run_products_orders_elt_transform(ctx):
    product_ds = ensure_sample_dataset("products")
    order_ds = ensure_sample_dataset("orders")
    if database.is_postgres():
        order_payload, product_payload = "o.payload", "p.payload"
        order_product_id = "o.payload->>'product_id'"
        product_id = "p.payload->>'product_id'"
    else:
        order_payload, product_payload = "o.payload", "p.payload"
        order_product_id = "json_extract(o.payload,'$.product_id')"
        product_id = "json_extract(p.payload,'$.product_id')"
    sql = (
        f"SELECT o.row_number AS order_row,{order_payload} AS order_payload,"
        f"{product_payload} AS product_payload "
        "FROM sample_demo_stage o LEFT JOIN sample_demo_stage p "
        f"ON {order_product_id}={product_id} "
        "WHERE o.run_id=? AND p.run_id=? AND o.dataset_id=? AND p.dataset_id=? "
        "ORDER BY o.row_number"
    )
    rows = database.fetch_all(sql, (
        ctx["run_id"], ctx["run_id"], order_ds["id"], product_ds["id"]))
    joined, order_row_numbers = [], []
    for row in rows:
        order = generic_data._decode(row["order_payload"])
        product = generic_data._decode(row["product_payload"]) or {}
        order_row_numbers.append(row["order_row"])
        joined.append({
            **order, "product_name": product.get("product_name"),
            "category": product.get("category"),
        })
    output_headers = [*ORDER_FIELDS, "product_name", "category"]
    accepted, rejected = validate_records(
        joined, {
            "fields": output_headers, "required": output_headers,
            "types": {"quantity": "integer", "unit_price": "number",
                      "total_amount": "number"},
            "formats": {"order_date": "date"},
            "constraints": {"quantity": {"gt": 0}, "unit_price": {"gte": 0},
                            "total_amount": {"gte": 0}},
        }, unique_by=["order_id"])
    output_id = _store_output(
        ctx, "Products and Orders ELT", output_headers, accepted, ["order_id"])
    if rejected:
        _quarantine_rejections(ctx, [
            {**issue, "source_key": "orders",
             "row_number": order_row_numbers[issue["row_number"] - 1]}
            for issue in rejected
        ])
    _record_lineage(ctx, f"dataset:{order_ds['id']}", f"dataset:{output_id}", "sql_join")
    _record_lineage(ctx, f"dataset:{product_ds['id']}", f"dataset:{output_id}", "sql_join")
    score = _quality_summary(ctx["run_id"], ctx["task"], len(joined), len(rejected))
    ctx["log"](f"Sample ELT SQL join produced {len(accepted)} rows, rejected {len(rejected)}")
    return {
        "processed": len(joined), "successful": len(accepted), "failed": len(rejected),
        "output_rows": len(accepted), "quality_score": score,
        "output_dataset_id": output_id,
    }


def run_sample_data_quality(ctx):
    customer_keys = [
        "customers", "customers_missing_email", "customers_invalid_email",
        "customers_invalid_date", "customers_duplicate",
    ]
    order_keys = [
        "orders", "orders_invalid_quantity", "orders_negative_quantity",
        "orders_invalid_date", "orders_unknown_customer",
    ]
    product_keys = ["products", "products_schema_inconsistent"]

    def combine(keys):
        records, locations = [], []
        datasets = {}
        for key in keys:
            datasets[key] = ensure_sample_dataset(key)
            rows = _read_records(key)
            records.extend(rows)
            locations.extend((key, index) for index in range(1, len(rows) + 1))
        return datasets, records, locations

    customer_ds, customer_records, customer_locations = combine(customer_keys)
    customers, bad_customers = validate_records(
        customer_records, CUSTOMER_QUALITY, unique_by=["customer_id"])
    product_ds, product_records, product_locations = combine(product_keys)
    products, bad_products = validate_records(
        product_records, PRODUCT_QUALITY, unique_by=["product_id"])
    valid_customer_ids = {item["customer_id"] for item in customers}
    valid_product_ids = {item["product_id"] for item in products}
    order_ds, order_records, order_locations = combine(order_keys)
    orders, bad_orders = validate_records(
        order_records, ORDER_QUALITY, unique_by=["order_id"],
        references={"customer_id": valid_customer_ids, "product_id": valid_product_ids})

    sources = {**customer_ds, **product_ds, **order_ds}
    rejected = []
    for errors, locations, records in (
            (bad_customers, customer_locations, customer_records),
            (bad_products, product_locations, product_records),
            (bad_orders, order_locations, order_records)):
        for issue in errors:
            key, row_number = locations[issue["row_number"] - 1]
            rejected.append({
                "source_key": key, "row_number": row_number,
                "record": issue["record"], "errors": issue["errors"],
            })
    with database.transaction(immediate=True) as con:
        for issue in rejected:
            dataset_id = sources[issue["source_key"]]["id"]
            payload = json.dumps(issue["record"], ensure_ascii=False, allow_nan=False)
            errors = json.dumps(issue["errors"], ensure_ascii=False, allow_nan=False)
            con.execute(
                "INSERT INTO quarantine(dataset_id,run_id,row_number,original_record,"
                "validation_errors,resolution_status,created_at) VALUES (?,?,?,?,?,?,?)",
                (dataset_id, ctx["run_id"], issue["row_number"], payload, errors,
                 "open", database.utc_now()))
            con.execute(
                "INSERT INTO record_errors(run_id,task,dataset_id,row_number,error,payload,created_at)"
                " VALUES (?,?,?,?,?,?,?)",
                (ctx["run_id"], ctx["task"], dataset_id, issue["row_number"],
                 "; ".join(issue["errors"]), payload, database.utc_now()))

    customer_output = _store_output(
        ctx, "Quality-passed Customers", CUSTOMER_FIELDS, customers, ["customer_id"])
    product_output = _store_output(
        ctx, "Quality-passed Products", PRODUCT_FIELDS, products, ["product_id"])
    order_output = _store_output(
        ctx, "Quality-passed Orders", ORDER_FIELDS, orders, ["order_id"])
    processed = len(customer_records) + len(product_records) + len(order_records)
    score = _quality_summary(
        ctx["run_id"], ctx["task"], processed, len(rejected),
        {"customers": len(bad_customers), "products": len(bad_products),
         "orders": len(bad_orders)})
    for source_id, output_id in (
            (customer_ds["customers"]["id"], customer_output),
            (product_ds["products"]["id"], product_output),
            (order_ds["orders"]["id"], order_output)):
        _record_lineage(ctx, f"dataset:{source_id}", f"dataset:{output_id}", "quality_filter")
    ctx["log"](f"Data quality accepted {processed - len(rejected)}/{processed}; "
               f"quarantined {len(rejected)}")
    return {
        "processed": processed, "successful": processed - len(rejected),
        "failed": len(rejected), "quality_score": score, "quarantined": len(rejected),
        "output_dataset_ids": [customer_output, product_output, order_output],
    }
