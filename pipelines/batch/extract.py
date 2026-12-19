"""Chunked Batch extraction."""
import csv
from itertools import islice
from pathlib import Path


def extract(ctx, batch_size=500):
    path = ctx.get("source")
    if not path:
        raise ValueError("Batch source path is required")
    path = Path(path)
    with path.open("r", newline="", encoding="utf-8-sig") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError("CSV source has no header")
        while True:
            batch = list(islice(reader, max(1, int(batch_size))))
            if not batch:
                break
            yield batch
