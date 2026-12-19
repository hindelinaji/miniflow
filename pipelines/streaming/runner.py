"""Streaming runner delegating CSV Replay to the existing stream implementation."""
from pipelines import resolve_dataset_path
import streaming


def replay_path(params):
    if params.get("source_type", "csv") != "csv":
        raise ValueError("Only CSV Replay is runtime-implemented; Kafka is optional")
    source_id = params.get("source_id")
    dataset_id = params.get("dataset_id")
    if dataset_id:
        if source_id:
            raise ValueError("Choose one replay source")
        from generic_data import csv_dataset_path
        return csv_dataset_path(dataset_id)
    if source_id:
        from sample_demos import sample_path
        return sample_path(source_id)
    return resolve_dataset_path()


def run_stream(ctx):
    path = replay_path(ctx["params"])
    streaming.validate_replay_source(path)
    return streaming.run_replay(ctx, path)
