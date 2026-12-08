from contextlib import contextmanager
from typing import Any, Generator, Sequence

import pymysql

from config import get_settings


@contextmanager
def get_mysql_readonly_connection() -> Generator[pymysql.connections.Connection, None, None]:
    """Yield a strictly READ-ONLY MySQL connection.

    Enforces `SET SESSION TRANSACTION READ ONLY` so no writes can ever happen
    against the operational source database.
    """
    cfg = get_settings().mysql
    conn = pymysql.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=15,
        read_timeout=120,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION TRANSACTION READ ONLY;")
        yield conn
    finally:
        conn.close()


def fetch_all_readonly(sql: str, params: Sequence[Any] | None = None) -> list[dict[str, Any]]:
    """Run a read-only SELECT query on MySQL and return all rows as dicts."""
    with get_mysql_readonly_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            return list(cur.fetchall())


def fetch_batches_readonly(
    sql: str,
    params: Sequence[Any] | None = None,
    batch_size: int | None = None,
) -> Generator[list[dict[str, Any]], None, None]:
    """Stream rows in batches from MySQL using a server-side SSDictCursor (read-only)."""
    size = batch_size or get_settings().batch_size
    cfg = get_settings().mysql
    conn = pymysql.connect(
        host=cfg.host,
        port=cfg.port,
        user=cfg.user,
        password=cfg.password,
        database=cfg.database,
        charset="utf8mb4",
        cursorclass=pymysql.cursors.SSDictCursor,
        connect_timeout=15,
        read_timeout=180,
        autocommit=True,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SET SESSION TRANSACTION READ ONLY;")
        with conn.cursor() as cur:
            cur.execute(sql, params or ())
            while True:
                rows = cur.fetchmany(size)
                if not rows:
                    break
                yield list(rows)
    finally:
        conn.close()
