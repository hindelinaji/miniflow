# Database

## SQLite

SQLite is the default. Set `DATABASE_URL=sqlite:///absolute/path/miniflow.db`.

## PostgreSQL

PostgreSQL 16 is the optional backend target. SQLite migrations run at startup and preserve existing records; migration 5 adds durable Kafka event storage. PostgreSQL has a matching migration script, but runtime compatibility must be marked unverified unless the opt-in PostgreSQL test is run against a disposable database.

## Backup

Stop the application, back up database files and upload directories together, or use `pg_dump` for PostgreSQL. Never use destructive `docker compose down -v` operations.
