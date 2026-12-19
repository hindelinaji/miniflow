"""Database access shared by the application, task workers, and migration tools."""
from contextlib import contextmanager
from collections.abc import Mapping
from datetime import date, datetime, timezone
import atexit
from pathlib import Path
import os
import re
import sqlite3
import threading
import time
from urllib.parse import unquote, urlsplit
import hashlib


ROOT = Path(__file__).parent


def _load_dotenv():
    env_file = ROOT / ".env"
    if not env_file.exists():
        return
    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip().strip("\"'")
        os.environ.setdefault(key.strip(), value)


_load_dotenv()


def utc_now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def _default_sqlite_url():
    return "sqlite:///" + str(ROOT / "miniflow.db").replace("\\", "/")


DATABASE_URL = os.environ.get("DATABASE_URL", _default_sqlite_url())
_pools = {}
_pool_pid = None
_pool_lock = threading.Lock()
_IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class Row(Mapping):
    """PostgreSQL row supporting both SQLite-style numeric and named indexing."""

    def __init__(self, names, values):
        self._names = tuple(names)
        self._values = tuple(self._normalize(value) for value in values)
        self._mapping = dict(zip(self._names, self._values))

    @staticmethod
    def _normalize(value):
        if isinstance(value, datetime):
            if value.tzinfo is not None:
                value = value.astimezone(timezone.utc).replace(tzinfo=None)
            return value.isoformat(sep=" ")
        if isinstance(value, date):
            return value.isoformat()
        return value

    def __getitem__(self, key):
        if isinstance(key, int):
            return self._values[key]
        return self._mapping[key]

    def __iter__(self):
        return iter(self._names)

    def __len__(self):
        return len(self._names)


class _PostgresCursor:
    def __init__(self, cursor):
        self._cursor = cursor
        self._names = tuple(column.name for column in (cursor.description or ()))
        self._returned_id = None
        self._returned_row = None

    @property
    def rowcount(self):
        return self._cursor.rowcount

    @property
    def lastrowid(self):
        if "id" not in self._names:
            return None
        row = self.fetchone()
        return row["id"] if row else None

    @property
    def description(self):
        return self._cursor.description

    def _row(self, values):
        return Row(self._names, values) if values is not None else None

    def fetchone(self):
        if self._returned_row is not None:
            row, self._returned_row = self._returned_row, None
            return row
        return self._row(self._cursor.fetchone())

    def fetchall(self):
        rows = self._cursor.fetchall()
        if self._returned_row is not None:
            rows.insert(0, tuple(self._returned_row[name] for name in self._names))
            self._returned_row = None
        return [self._row(row) for row in rows]

    def fetchmany(self, size=None):
        rows = self._cursor.fetchmany(size) if size is not None else self._cursor.fetchmany()
        return [self._row(row) for row in rows]


def _postgres_placeholders(query):
    """Convert qmark placeholders without changing question marks in SQL strings."""
    output = []
    quote = None
    i = 0
    while i < len(query):
        char = query[i]
        if quote:
            output.append(char)
            if char == quote:
                if i + 1 < len(query) and query[i + 1] == quote:
                    output.append(query[i + 1])
                    i += 1
                else:
                    quote = None
        elif char in ("'", '"'):
            quote = char
            output.append(char)
        elif char == "?":
            output.append("%s")
        else:
            output.append(char)
        i += 1
    return "".join(output)


def _database_url(database="main"):
    if database == "main":
        return os.environ.get("DATABASE_URL", DATABASE_URL)
    if database == "warehouse":
        return os.environ.get("WAREHOUSE_DATABASE_URL")
    if database == "assets":
        return os.environ.get("ASSETS_DATABASE_URL")
    raise ValueError(f"Unknown database name: {database}")


def _is_postgres_url(url):
    return bool(url and url.startswith(("postgresql://", "postgres://")))


def is_postgres(database="main"):
    url = _database_url(database)
    if database != "main" and not url:
        url = _database_url("main")
    return _is_postgres_url(url)


def _sqlite_path(database):
    url = _database_url(database)
    if url and url.startswith("sqlite:///"):
        value = unquote(url[len("sqlite:///"):])
        if len(value) >= 3 and value[1:3] == ":/":
            value = value.replace("/", "\\")
        path = Path(value)
        return path if path.is_absolute() else ROOT / path
    if database == "warehouse":
        base = Path(os.environ.get("PROJECT_DIR", Path.home() / "projet_cyber"))
        return base / "data" / "miniflow" / "warehouse_miniflow.db"
    if database == "assets":
        return ROOT / "assets.db"
    return ROOT / "miniflow.db"


def sqlite_connection(path):
    """Open a SQLite file for fallback operation or read-only migration input."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=30)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    return con


class Connection:
    def __init__(self, raw, pool=None):
        self._raw = raw
        self._pool = pool
        self._closed = False

    def execute(self, query, params=()):
        if self._pool is None:
            return self._raw.execute(query, params)
        return _PostgresCursor(self._raw.execute(
            _postgres_placeholders(query), params))

    def executemany(self, query, rows):
        if self._pool is None:
            return self._raw.executemany(query, rows)
        cursor = self._raw.cursor()
        cursor.executemany(_postgres_placeholders(query), rows)
        return _PostgresCursor(cursor)

    def executescript(self, script):
        if self._pool is not None:
            raise RuntimeError("Use db.initialize_schema() for PostgreSQL schemas")
        return self._raw.executescript(script)

    def commit(self):
        self._raw.commit()

    def rollback(self):
        self._raw.rollback()

    def close(self):
        if self._closed:
            return
        self._closed = True
        if self._pool is None:
            self._raw.close()
        else:
            try:
                if self._raw.info.transaction_status:
                    self._raw.rollback()
            finally:
                self._pool.putconn(self._raw)

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            if exc_type is None:
                self.commit()
            else:
                self.rollback()
        finally:
            self.close()


def _get_pool(url):
    global _pool_pid, _pools
    pid = os.getpid()
    with _pool_lock:
        if _pool_pid != pid:
            _pools = {}
            _pool_pid = pid
        pool = _pools.get(url)
        if pool is None:
            try:
                from psycopg_pool import ConnectionPool
            except ImportError as exc:
                raise RuntimeError(
                    "PostgreSQL is configured but psycopg v3 is missing. "
                    "Install dependencies with `pip install -r requirements.txt`."
                ) from exc

            def configure(connection):
                connection.execute("SET TIME ZONE 'UTC'")
                connection.commit()

            pool = ConnectionPool(
                conninfo=url, min_size=1, max_size=10, open=True,
                configure=configure)
            _pools[url] = pool
        return pool


def _close_pool():
    for pool in _pools.values():
        pool.close()


atexit.register(_close_pool)


def connection(database="main"):
    url = _database_url(database)
    if database != "main" and not url:
        url = _database_url("main")
    if _is_postgres_url(url):
        pool = _get_pool(url)
        return Connection(pool.getconn(timeout=30), pool)
    return Connection(sqlite_connection(_sqlite_path(database)))


@contextmanager
def transaction(database="main", *, immediate=False):
    con = connection(database)
    try:
        if immediate and not is_postgres(database):
            con.execute("BEGIN IMMEDIATE")
        yield con
        con.commit()
    except BaseException:
        con.rollback()
        raise
    finally:
        con.close()


def lock_key(con, key):
    """Serialize a named write in PostgreSQL. SQLite callers use BEGIN IMMEDIATE."""
    if is_postgres():
        con.execute("SELECT pg_advisory_xact_lock(hashtext(?))", (key,))


def work_namespace():
    if is_postgres():
        url = urlsplit(_database_url())
        identity = f"{url.hostname}:{url.port or 5432}{url.path}"
    else:
        identity = str(_sqlite_path("main").resolve())
    return hashlib.sha256(identity.encode()).hexdigest()[:16]


@contextmanager
def runtime_lock():
    """Allow one server or migration owner for the main database."""
    if is_postgres():
        with connection() as con:
            acquired = con.execute(
                "SELECT pg_try_advisory_lock(hashtext('miniflow:runtime'))").fetchone()[0]
            if not acquired:
                raise RuntimeError("Another MiniFlow server or migration owns the database")
            con.commit()
            try:
                yield
            finally:
                con.execute("SELECT pg_advisory_unlock(hashtext('miniflow:runtime'))")
        return
    path = _sqlite_path("main")
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + ".runlock").open("a+b") as handle:
        if os.name == "nt":
            import msvcrt
            if not os.fstat(handle.fileno()).st_size:
                handle.write(b"\0")
                handle.flush()
            handle.seek(0)
            try:
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            except OSError as exc:
                raise RuntimeError("Another MiniFlow server owns the database") from exc
        else:
            import fcntl
            try:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError as exc:
                raise RuntimeError("Another MiniFlow server owns the database") from exc
        yield


def execute(query, params=(), database="main"):
    with transaction(database) as con:
        cur = con.execute(query, params)
        return {"rowcount": cur.rowcount, "lastrowid": cur.lastrowid}


def executemany(query, rows, database="main"):
    with transaction(database) as con:
        cur = con.executemany(query, rows)
        return cur.rowcount


def fetch_all(query, params=(), database="main"):
    with connection(database) as con:
        return [dict(row) for row in con.execute(query, params).fetchall()]


def fetch_one(query, params=(), database="main"):
    with connection(database) as con:
        row = con.execute(query, params).fetchone()
        return dict(row) if row else None


def upsert(table, values, conflict_columns, database="main"):
    identifiers = [table, *values.keys(), *conflict_columns]
    if not all(_IDENTIFIER.fullmatch(name) for name in identifiers):
        raise ValueError("Invalid SQL identifier in upsert")
    columns = list(values)
    updates = [name for name in columns if name not in conflict_columns]
    statement = (f"INSERT INTO {table} ({','.join(columns)}) "
                 f"VALUES ({','.join('?' for _ in columns)}) "
                 f"ON CONFLICT ({','.join(conflict_columns)}) ")
    if updates:
        statement += "DO UPDATE SET " + ",".join(
            f"{name}=excluded.{name}" for name in updates)
    else:
        statement += "DO NOTHING"
    return execute(statement, tuple(values[name] for name in columns), database)


def ensure_sqlite_column(con, table, column, definition):
    if not all(_IDENTIFIER.fullmatch(name) for name in (table, column)):
        raise ValueError("Invalid SQL identifier")
    columns = {row[1] for row in con.execute(f"PRAGMA table_info({table})")}
    if column not in columns:
        con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {definition}")


SCHEMA_VERSION = 8


def _apply_schema_sql(con, script):
    for statement in script.split(";"):
        if statement.strip():
            con.execute(statement)


def _upgrade_v1(con, postgres):
    integer = "BIGINT" if postgres else "INTEGER"
    real = "DOUBLE PRECISION" if postgres else "REAL"
    timestamp = "TIMESTAMPTZ" if postgres else "TEXT"
    for table, column, definition in (
        ("task_runs", "result", "TEXT"),
        ("alerts", "status", "TEXT DEFAULT 'new'"),
        ("alerts", "playbook_run_id", integer),
        ("alerts", "risk_score", real),
        ("alerts", "source", "TEXT"),
        ("runs", "category", "TEXT"),
        ("runs", "error", "TEXT"),
        ("task_runs", "metrics", "TEXT"),
        ("stream_events", "stream_key", "TEXT NOT NULL DEFAULT 'main'"),
        ("stream_events", "source_offset", integer),
        ("stream_checkpoint", "updated_at", timestamp),
        ("stream_checkpoint", "source_signature", "TEXT"),
        ("stream_checkpoint", "processed_count", integer + " NOT NULL DEFAULT 0"),
        ("stream_checkpoint", "failed_count", integer + " NOT NULL DEFAULT 0"),
        ("stream_events", "run_id", integer),
        ("dataset_events", "fingerprint", "TEXT"),
        ("datasets", "key_columns", "TEXT NOT NULL DEFAULT '[]'"),
        ("pipeline_configs", "task_options", "TEXT NOT NULL DEFAULT '{}'"),
    ):
        if postgres:
            con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {definition}")
        else:
            ensure_sqlite_column(con, table, column, definition)
    con.execute("CREATE UNIQUE INDEX IF NOT EXISTS uq_alert_identity "
                "ON alerts(ts,src_ip,dst_ip)")
    con.execute("CREATE UNIQUE INDEX IF NOT EXISTS uq_dataset_event_identity "
                "ON dataset_events(dataset_id,fingerprint)")
    con.execute("CREATE INDEX IF NOT EXISTS ix_stream_events_run ON stream_events(run_id)")


def _upgrade_v2(con, schema_dir, backend):
    from stream_progress import upgrade_legacy_checkpoints

    script = (schema_dir / f"002_stream_progress.{backend}.sql").read_text(encoding="utf-8")
    _apply_schema_sql(con, script)
    con.execute("UPDATE runs SET interrupted=1 WHERE status='failed' "
                "AND error='Interrupted by server shutdown'")
    upgrade_legacy_checkpoints(con)


def _upgrade_v3(con, schema_dir, backend):
    script = (schema_dir / f"003_platform.{backend}.sql").read_text(encoding="utf-8")
    _apply_schema_sql(con, script)


def _upgrade_v4(con, schema_dir, backend):
    script = (schema_dir / f"004_sample_workflows.{backend}.sql").read_text(encoding="utf-8")
    _apply_schema_sql(con, script)


def _upgrade_v5(con, schema_dir, backend):
    script = (schema_dir / f"005_kafka_events.{backend}.sql").read_text(encoding="utf-8")
    _apply_schema_sql(con, script)


def _upgrade_v6(con, postgres):
    for table, column, definition in (
        ("alerts", "source_status", "TEXT"),
        ("stream_events", "risk_score", "DOUBLE PRECISION" if postgres else "REAL"),
        ("stream_events", "source_status", "TEXT"),
    ):
        if postgres:
            con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {column} {definition}")
        else:
            ensure_sqlite_column(con, table, column, definition)


def _upgrade_v7(con):
    from pipelines import estimate_risk_score

    alerts = con.execute(
        "SELECT id,severity,anomaly FROM alerts "
        "WHERE risk_score IS NULL AND anomaly IS NOT NULL").fetchall()
    for alert in alerts:
        con.execute(
            "UPDATE alerts SET risk_score=? WHERE id=? AND risk_score IS NULL",
            (estimate_risk_score(alert["severity"], alert["anomaly"]), alert["id"]))


def initialize_schema():
    postgres = is_postgres()
    backend = "postgres" if postgres else "sqlite"
    schema_dir = ROOT / "schema"
    script = (schema_dir / f"{backend}.sql").read_text(encoding="utf-8")
    with connection() as con:
        if postgres:
            lock_key(con, "miniflow:schema")
            _apply_schema_sql(con, script)
        else:
            con.execute("PRAGMA journal_mode=WAL")
            con.executescript("BEGIN IMMEDIATE;\n" + script)
        applied = {row[0] for row in con.execute("SELECT version FROM schema_migrations").fetchall()}
        if applied - set(range(1, SCHEMA_VERSION + 1)):
            raise RuntimeError("Database schema is newer than this MiniFlow release")
        # Earlier builds added columns under the same version 1 marker.
        if 1 in applied and 2 not in applied:
            _upgrade_v1(con, postgres)
        for version, upgrade in (
            (1, lambda: _upgrade_v1(con, postgres)),
            (2, lambda: _upgrade_v2(con, schema_dir, backend)),
            (3, lambda: _upgrade_v3(con, schema_dir, backend)),
            (4, lambda: _upgrade_v4(con, schema_dir, backend)),
            (5, lambda: _upgrade_v5(con, schema_dir, backend)),
            (6, lambda: _upgrade_v6(con, postgres)),
            (7, lambda: _upgrade_v7(con)),
            (8, lambda: con.execute("CREATE TABLE IF NOT EXISTS playbook_dispatch_pauses "
                                    "(pipeline TEXT PRIMARY KEY)")),
        ):
            if version not in applied:
                upgrade()
                con.execute("INSERT INTO schema_migrations(version,applied_at) "
                            "VALUES (?, CURRENT_TIMESTAMP)", (version,))



def wait_for_database(timeout=30, interval=1):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            with connection() as con:
                con.execute("SELECT 1")
            return
        except RuntimeError as exc:
            if "psycopg v3 is missing" in str(exc):
                raise
            last_error = exc
        except Exception as exc:
            last_error = exc
        time.sleep(interval)
    backend = "PostgreSQL" if is_postgres() else "SQLite"
    raise RuntimeError(
        f"Could not connect to {backend} within {timeout} seconds. "
        "Check DATABASE_URL, database availability, and credentials."
    ) from last_error

