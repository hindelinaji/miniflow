# Streaming

CSV replay remains IMPLEMENTED and is the default. It supports offsets, generations, checkpoints, pause/unpause, replay confirmation, finite continuation, and interruption resume.

Kafka is OPTIONAL. Enable it only after installing a Kafka client package and setting `MINIFLOW_KAFKA_ENABLED=1`, `MINIFLOW_KAFKA_BROKERS`, `MINIFLOW_KAFKA_TOPIC`, and `MINIFLOW_KAFKA_GROUP`. `/api/kafka` reports configuration and local client availability. Kafka runtime publishing/consumption is not claimed until a client package and broker integration are verified. The Docker profile provides a Redpanda-compatible broker without changing normal SQLite startup:

    docker compose --profile kafka up -d kafka
