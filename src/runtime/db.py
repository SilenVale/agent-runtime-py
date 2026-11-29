from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import psycopg

from runtime.config import get_database_url


def get_connection(dsn: str | None = None) -> psycopg.Connection:
    """Open a new psycopg connection (autocommit=False, PostgreSQL default READ COMMITTED)."""
    return psycopg.connect(dsn or get_database_url(), autocommit=False)


@contextmanager
def open_connection(dsn: str | None = None) -> Iterator[psycopg.Connection]:
    """Yield a short-lived connection and close it immediately on exit."""
    conn = get_connection(dsn)
    try:
        yield conn
    finally:
        conn.close()


def apply_migration(conn: psycopg.Connection, sql_path: Path) -> None:
    """Execute a SQL migration file within a transaction."""
    sql = sql_path.read_text(encoding="utf-8")
    with conn.transaction():
        with conn.cursor() as cur:
            cur.execute(sql)
