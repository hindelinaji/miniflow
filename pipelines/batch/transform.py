"""Reusable Batch transformation hook."""


def transform(ctx, chunks, transformer=None):
    for chunk in chunks:
        yield transformer(chunk) if transformer else chunk
