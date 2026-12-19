"""Streaming checkpoint compatibility helpers."""
from stream_progress import checkpoint_key, read_progress
import db


def get_checkpoint(pipeline):
    key = checkpoint_key(pipeline)
    with db.connection() as con:
        return read_progress(con, key)
