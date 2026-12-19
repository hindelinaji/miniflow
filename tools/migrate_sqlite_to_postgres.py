"""Idempotently copy existing SQLite databases into the configured PostgreSQL DB."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sys
import sqlite3
from contextlib import ExitStack, closing

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import db as database  # noqa: E402
from stream_progress import upgrade_legacy_checkpoints  # noqa: E402

BATCH_SIZE = 1000
TIMESTAMP_COLUMNS = {
    "started", "ended", "ts", "last_modified", "last_triggered", "updated_at", "created_at",
    "archived_at", "reported_at", "resumed_at",
}
JSON_COLUMNS = {"datasets": {"headers", "mapping"}, "dataset_events": {"payload"},
                "record_errors": {"payload"}}
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def sources_from_options(source_args):
    if source_args:
        paths = [Path(value).expanduser().resolve() for value in source_args]
        missing = [path for path in paths if not path.is_file()]
        if missing:
            raise FileNotFoundError(
                "SQLite source file(s) not found: " +
                ", ".join(str(path) for path in missing))
    else:
        paths = [ROOT / "miniflow.db", ROOT / "assets.db"]
        project_dir = Path(os.environ.get("PROJECT_DIR", Path.home() / "projet_cyber"))
        paths.append(project_dir / "data" / "miniflow" / "warehouse_miniflow.db")
    unique = []
    seen = set()
    for path in paths:
        path = path.resolve()
        if path.exists() and path not in seen:
            unique.append(path)
            seen.add(path)
    if not unique:
        raise FileNotFoundError("No SQLite database files were found.")
    return unique


def validate_identifier(value):
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Unexpected SQLite identifier: {value!r}")
    return '"' + value + '"'


def table_info(sqlite_con, table):
    columns = sqlite_con.execute(
        f"PRAGMA table_info({validate_identifier(table)})").fetchall()
    names = [row["name"] for row in columns]
    primary_key = [row["name"] for row in sorted(
        (row for row in columns if row["pk"]), key=lambda item: item["pk"])]
    if not primary_key:
        raise ValueError(f"Table {table} has no primary key; cannot migrate idempotently.")
    return names, primary_key


def source_tables(sqlite_con):
    return [row[0] for row in sqlite_con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' "
        "AND name NOT LIKE 'sqlite_%' AND name<>'schema_migrations' ORDER BY name")]


def canonical_value(name, value, json_fields=()):
    if value is None:
        return None
    if name in json_fields:
        return json.loads(value) if isinstance(value, str) else value
    if name not in TIMESTAMP_COLUMNS or not isinstance(value, (str, datetime)):
        return value
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is not None:
        parsed = parsed.astimezone(timezone.utc).replace(tzinfo=None)
    return parsed.isoformat(timespec="microseconds")


def _ordering(columns, text_keys=(), postgres=False):
    terms = []
    for name in columns:
        column = validate_identifier(name)
        if not postgres and name in TIMESTAMP_COLUMNS:
            column = f"miniflow_utc_key({column})"
        elif name in text_keys:
            column += ' COLLATE "C"' if postgres else ' COLLATE BINARY'
        terms.append(column)
    return ",".join(terms)


def _rows(cursor):
    while batch := cursor.fetchmany(BATCH_SIZE):
        yield from batch


def table_checksum(rows, columns, json_fields=()):
    count = 0
    digest = hashlib.sha256()
    for row in rows:
        values = [canonical_value(column, row[column], json_fields) for column in columns]
        digest.update(json.dumps(values, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
                                 allow_nan=False).encode("utf-8"))
        digest.update(b"\n")
        count += 1
    return count, digest.hexdigest()


def migrate_table(target, source, table, columns, primary_key, text_keys):
    table_name = validate_identifier(table)
    projection = ",".join(validate_identifier(name) for name in columns)
    source_select = f"SELECT {projection} FROM {table_name} ORDER BY {_ordering(primary_key, text_keys)}"
    target_select = (f"SELECT {projection} FROM {table_name} ORDER BY "
                     f"{_ordering(primary_key, text_keys, postgres=True)}")
    updates = [validate_identifier(name) for name in columns if name not in primary_key]
    conflict = ("DO UPDATE SET " + ",".join(f"{name}=EXCLUDED.{name}" for name in updates)
                if updates else "DO NOTHING")
    json_fields = JSON_COLUMNS.get(table, set())
    placeholders = ",".join("?::jsonb" if name in json_fields else "?" for name in columns)
    statement = (f"INSERT INTO {table_name} ({projection}) VALUES ({placeholders}) "
                 f"ON CONFLICT ({','.join(validate_identifier(key) for key in primary_key)}) {conflict}")
    cursor = source.execute(source_select)
    key_positions = [columns.index(key) for key in primary_key]
    previous_key = None
    while rows := cursor.fetchmany(BATCH_SIZE):
        batch = []
        for row in rows:
            converted = []
            for column in columns:
                value = canonical_value(column, row[column], json_fields)
                if value is not None and column in json_fields:
                    value = json.dumps(value, ensure_ascii=False, allow_nan=False)
                converted.append(value)
            key = tuple(converted[position] for position in key_positions)
            if key == previous_key:
                raise RuntimeError(f"Canonical primary key collision in {table}")
            previous_key = key
            batch.append(tuple(converted))
        target.executemany(statement, batch)
    count, checksum = table_checksum(_rows(source.execute(source_select)), columns, json_fields)
    # A server-side cursor avoids buffering the PostgreSQL verification result in client memory.
    with target._raw.cursor(name="verify_" + table) as cursor:
        cursor.execute(target_select)
        pg_rows = (dict(zip(columns, values)) for values in _rows(cursor))
        target_count, target_hash = table_checksum(pg_rows, columns, json_fields)
    if (count, checksum) != (target_count, target_hash):
        raise RuntimeError(f"Parity check failed for {table}: source rows={count}, "
                           f"destination rows={target_count}")
    return count, checksum


def set_identity_sequences(target, tables):
    for _source, _path, table, columns, primary_key, _text_keys in tables:
        if "id" not in columns or primary_key != ["id"]:
            continue
        sequence = target.execute("SELECT pg_get_serial_sequence(?, 'id')", (table,)).fetchone()[0]
        if sequence:
            quoted = validate_identifier(table)
            value = target.execute(f"SELECT COALESCE(MAX(id), 0)+1 FROM {quoted}").fetchone()[0]
            target.execute(f'ALTER TABLE {quoted} ALTER COLUMN "id" RESTART WITH {int(value)}')


def migrate(paths):
    if not database.is_postgres():
        raise RuntimeError("DATABASE_URL must select PostgreSQL for this migration")
    database.wait_for_database()
    with database.runtime_lock():
        _migrate(paths)


def _migrate(paths):
    database.initialize_schema()
    results = []
    with ExitStack() as stack:
        tables = []
        found = set()
        for path in paths:
            source = stack.enter_context(closing(sqlite3.connect(path.as_uri()+"?mode=ro", uri=True)))
            source.row_factory = sqlite3.Row
            source.create_function("miniflow_utc_key", 1, lambda value: canonical_value("ts", value),
                                   deterministic=True)
            source.execute("BEGIN")
            if source.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                              "AND name='schema_migrations'").fetchone():
                versions = {row[0] for row in source.execute("SELECT version FROM schema_migrations")}
                if versions - set(range(1, database.SCHEMA_VERSION + 1)):
                    raise ValueError("SQLite source schema is newer than this MiniFlow release")
            for table in source_tables(source):
                if table in found:
                    raise ValueError(f"Table {table!r} exists in more than one source")
                found.add(table)
                columns, primary_key = table_info(source, table)
                text_keys = {row["name"] for row in source.execute(
                    f"PRAGMA table_info({validate_identifier(table)})")
                    if any(part in row["type"].upper() for part in ("TEXT", "CHAR", "CLOB"))}
                tables.append((source, path, table, columns, primary_key, text_keys))
        # Copy referenced rows before ingestion history and checkpoint archives.
        dependencies = {"datasets": 0, "runs": 1, "stream_progress": 2}
        tables.sort(key=lambda item: (dependencies.get(item[2], 3), item[2]))
        with database.transaction() as target:
            database.lock_key(target, "miniflow:migration")
            for _, _, table, columns, _, _ in tables:
                names = {row["column_name"] for row in target.execute(
                    "SELECT column_name FROM information_schema.columns WHERE table_schema=current_schema() "
                    "AND table_name=?", (table,)).fetchall()}
                if not set(columns).issubset(names):
                    raise ValueError(f"Destination schema does not match source table {table!r}")
                target.execute(f"LOCK TABLE {validate_identifier(table)} IN SHARE ROW EXCLUSIVE MODE")
            for source, path, table, columns, primary_key, text_keys in tables:
                # Timestamp primary keys have a text representation in SQLite only.
                text_keys = text_keys - TIMESTAMP_COLUMNS
                count, checksum = migrate_table(target, source, table, columns, primary_key, text_keys)
                results.append((path.name, table, count, checksum))
            set_identity_sequences(target, tables)
            # An older source may contain checkpoint rows written before namespaces existed.
            if "stream_progress" not in found:
                upgrade_legacy_checkpoints(target)
            if any(table == "runs" and "interrupted" not in columns
                   for _, _, table, columns, _, _ in tables):
                target.execute("UPDATE runs SET interrupted=1 WHERE status='failed' "
                               "AND error='Interrupted by server shutdown'")
    for filename, table, count, checksum in results:
        print(f"{filename} | {table} | rows={count} | sha256={checksum}")
    print(f"Migration verified and committed: {len(results)} tables from {len(paths)} SQLite file(s).")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source", action="append", default=None, metavar="SQLITE_FILE",
        help="SQLite file to migrate; repeat for each file. Defaults to project DBs.")
    args = parser.parse_args()
    migrate(sources_from_options(args.source))


if __name__ == "__main__":
    main()
