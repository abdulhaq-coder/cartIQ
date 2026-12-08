from datetime import date
from pathlib import Path
from typing import Iterable

from prefect import flow, get_run_logger, task
from psycopg2 import extras, sql

from config import get_settings
from db import get_postgres_connection

SCHEMA_SQL_PATH = Path(__file__).resolve().parent.parent / "sql" / "schema.sql"


@task(name="init-warehouse-schema", retries=2, retry_delay_seconds=5)
def init_warehouse_schema_task() -> str:
    """Create schema, Star Schema tables, Unknown (id=0) rows, indexes, and KPI view."""
    logger = get_run_logger()
    cfg = get_settings().postgres
    ddl = SCHEMA_SQL_PATH.read_text(encoding="utf-8")

    with get_postgres_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("CREATE SCHEMA IF NOT EXISTS {};").format(sql.Identifier(cfg.schema))
            )
            cur.execute(
                sql.SQL("SET search_path TO {};").format(sql.Identifier(cfg.schema))
            )
            cur.execute(ddl)

    logger.info("Warehouse schema verified/initialized in '%s.%s'.", cfg.database, cfg.schema)
    return cfg.schema


def ensure_dates_exist(conn, dates: Iterable[date]) -> int:
    """Upsert any new calendar dates into dim_date."""
    unique_dates = sorted({d for d in dates if d is not None})
    if not unique_dates:
        return 0

    rows = []
    for d in unique_dates:
        date_id = int(d.strftime("%Y%m%d"))
        iso_dow = d.isoweekday()  # 1=Mon .. 7=Sun
        quarter = (d.month - 1) // 3 + 1
        rows.append(
            (
                date_id,
                d,
                d.year,
                quarter,
                d.month,
                d.strftime("%B"),
                d.isocalendar()[1],
                d.day,
                iso_dow,
                d.strftime("%A"),
                iso_dow >= 6,
            )
        )

    query = """
        INSERT INTO dim_date (
            date_id, full_date, year, quarter, month, month_name,
            week_of_year, day_of_month, day_of_week, day_name, is_weekend
        ) VALUES %s
        ON CONFLICT (date_id) DO NOTHING;
    """
    with conn.cursor() as cur:
        extras.execute_values(cur, query, rows, page_size=500)
    return len(rows)


@flow(name="init-schema-flow")
def init_schema_flow() -> str:
    return init_warehouse_schema_task()
