from contextlib import contextmanager
from typing import Any, Generator, Sequence

import psycopg2
from psycopg2 import extras, sql

from config import get_settings


@contextmanager
def get_postgres_connection(
    autocommit: bool = False,
) -> Generator[psycopg2.extensions.connection, None, None]:
    """Yield a PostgreSQL connection scoped to the configured PG_SCHEMA."""
    cfg = get_settings().postgres
    conn = psycopg2.connect(
        host=cfg.host,
        port=cfg.port,
        dbname=cfg.database,
        user=cfg.user,
        password=cfg.password,
        connect_timeout=15,
    )
    conn.autocommit = autocommit
    try:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("SET search_path TO {};").format(sql.Identifier(cfg.schema))
            )
        if not autocommit:
            conn.commit()
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def execute_values_upsert(
    conn: psycopg2.extensions.connection,
    query: str,
    rows: Sequence[tuple[Any, ...]],
    page_size: int = 1000,
) -> int:
    """Bulk-insert/upsert rows via psycopg2.extras.execute_values."""
    if not rows:
        return 0
    with conn.cursor() as cur:
        extras.execute_values(cur, query, rows, page_size=page_size)
    return len(rows)
