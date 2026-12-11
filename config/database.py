from contextlib import contextmanager
import json
import sqlite3
from datetime import datetime, timezone
from uuid import uuid4
from urllib.parse import unquote, urlsplit

import pandas as pd

from config.settings import DATABASE_URL, ROOT, directory


def now():
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class Database:
    def __init__(self, connection, postgres):
        self.connection = connection
        self.postgres = postgres

    def execute(self, sql, params=()):
        if self.postgres:
            sql = sql.replace("?", "%s")
        return self.connection.execute(sql, params)

    def many(self, sql, rows):
        if self.postgres:
            sql = sql.replace("?", "%s")
        cursor = self.connection.cursor()
        try:
            cursor.executemany(sql, rows)
        finally:
            cursor.close()

    def rows(self, sql, params=()):
        return [dict(row) for row in self.execute(sql, params).fetchall()]

    def value(self, sql, params=(), default=None):
        row = self.execute(sql, params).fetchone()
        return next(iter(dict(row).values())) if row else default

    def frame(self, sql, params=()):
        cursor = self.execute(sql, params)
        columns = [column[0] for column in cursor.description]
        return pd.DataFrame.from_records([tuple(dict(row).values()) for row in cursor], columns=columns)

    def meta(self, key, default=None):
        return self.value("SELECT value FROM metadata WHERE key=?", (key,), default)

    def set_meta(self, key, value):
        self.execute("INSERT INTO metadata VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                     (key, str(value)))

    def touch(self):
        self.set_meta("revision", uuid4().hex)


class DatabaseConfigurationError(ValueError):
    pass


@contextmanager
def connect(database_url=None):
    url = DATABASE_URL if database_url is None else database_url
    postgres = not url.startswith("sqlite:")
    if postgres:
        import psycopg
        from psycopg.rows import dict_row
        if url.startswith(("postgresql://", "postgres://")):
            password = urlsplit(url).password
            if password is not None and unquote(password) in {"CHANGE_ME", "<mot-de-passe>"}:
                raise DatabaseConfigurationError(
                    "DATABASE_URL contient encore le mot de passe d’exemple. "
                    "Exécutez python cli.py configure-db."
                )
        connection = psycopg.connect(url, row_factory=dict_row, connect_timeout=5)
    else:
        file = url.removeprefix("sqlite:///") or directory().joinpath("smartcommerce.db")
        connection = sqlite3.connect(file, timeout=30)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys=ON")
        connection.execute("PRAGMA busy_timeout=30000")
    try:
        with connection:
            yield Database(connection, postgres)
    finally:
        connection.close()


def create_schema(database_url=None):
    with connect(database_url) as db:
        if not db.postgres:
            db.execute("PRAGMA journal_mode=WAL")
        for filename in ("schema.sql", "seed.sql"):
            sql = (ROOT / "database" / filename).read_text(encoding="utf-8-sig")
            for statement in sql.split(";"):
                if statement.strip():
                    db.execute(statement)
        if db.postgres:
            db.execute("ALTER TABLE sales_predictions ADD COLUMN IF NOT EXISTS horizon INTEGER NOT NULL "
                       "DEFAULT 30 CHECK (horizon IN (7,30))")
        elif "horizon" not in {row["name"] for row in db.rows("PRAGMA table_info(sales_predictions)")}:
            db.execute("ALTER TABLE sales_predictions ADD COLUMN horizon INTEGER NOT NULL DEFAULT 30 "
                       "CHECK (horizon IN (7,30))")


@contextmanager
def processing_log(name):
    from time import perf_counter
    log_id, started, clock = uuid4().hex, now(), perf_counter()
    with connect() as db:
        db.execute("INSERT INTO processing_logs(log_id,process_name,start_time,status) VALUES (?,?,?,'running')",
                   (log_id, name, started))
    result = {}
    status, message = "success", None
    try:
        yield result
    except BaseException as error:
        status, message = "failed", str(error)[:4000]
        raise
    finally:
        with connect() as db:
            db.execute(
                "UPDATE processing_logs SET end_time=?, execution_duration=?, processed_records=?, "
                "status=?, error_message=?, details=? WHERE log_id=?",
                (now(), perf_counter() - clock, result.get("records"), status, message,
                 json.dumps(result, default=str, ensure_ascii=False), log_id),
            )
