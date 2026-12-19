# Streaming Processing

The existing CSV Replay implementation remains the default and is wrapped by `pipelines/streaming/`. It processes records event-by-event or in batches, advances checkpoint offsets, persists events and alerts, quarantines malformed records, and supports pause, stop, resume, replay, and finite continuation.

Modular files cover sources, consumers, checkpoints, and event normalization. Kafka is optional and has a real `confluent-kafka` consumer implementation, but broker execution is not claimed without a running integration environment.
