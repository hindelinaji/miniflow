"""Batch load strategy wrapper."""


def load(ctx, chunks, strategy="etl", loader=None):
    processed = 0
    for chunk in chunks:
        if loader:
            processed += int(loader(chunk) or len(chunk))
        else:
            processed += len(chunk)
    ctx["log"](f"{strategy.upper()} batch processed {processed} records")
    return {"processed": processed, "successful": processed, "failed": 0}
