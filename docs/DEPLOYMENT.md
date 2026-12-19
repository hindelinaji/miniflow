# Deployment

Local SQLite:

    python -m pip install -r requirements.txt
    python run.py seed
    python run.py

PostgreSQL:

    docker compose up -d --wait postgres
    python run.py

Do not remove existing volumes. Kafka:

    docker compose --profile kafka up -d kafka

Kafka remains optional and is disabled for normal startup.
