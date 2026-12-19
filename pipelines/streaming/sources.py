"""Streaming source adapters."""
from pathlib import Path


def csv_source(path):
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(str(path))
    return path
