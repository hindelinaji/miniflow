"""Batch runner integrating existing ETL/ELT and generic ingestion functions."""
from .extract import extract
from .transform import transform
from .load import load


def run_batch(ctx, strategy="etl", batch_size=500):
    if strategy not in {"etl", "elt"}:
        raise ValueError("Batch strategy must be etl or elt")
    params = ctx.get("params") if isinstance(ctx, dict) else {}
    if isinstance(params, dict) and params.get("dataset_id"):
        import generic_data
        return generic_data.ingest_dataset(
            ctx, batch_size=batch_size,
            timeout=max(1, int(ctx.get("timeout", 10))),
            max_bytes=max(0, int(ctx.get("max_bytes", 10*1024*1024))))

    import pipelines
    if strategy == "etl":
        pipelines.etl_extract(ctx)
        pipelines.etl_transform(ctx)
        pipelines.etl_validate(ctx)
        return pipelines.etl_load(ctx)
    pipelines.elt_load_raw(ctx)
    return pipelines.elt_transform_sql(ctx)
