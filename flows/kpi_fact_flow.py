"""Prefect KPI tasks that aggregate MySQL receipt items into PostgreSQL fact_kpi."""

from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Callable

from prefect import flow, get_run_logger, task

from db import execute_values_upsert, fetch_batches_readonly, get_postgres_connection
from transforms import (
    detect_qty_anomaly,
    normalize_brand,
    normalize_category,
    normalize_city,
    parse_size,
)

ALL_ID = 0
UNKNOWN_ID = -1

KPI_CITY_VOLUME = "city_volume"
KPI_CITY_CATEGORY_SHARE = "city_category_share"
KPI_CITY_CATEGORY_BRAND_SHARE = "city_category_brand_share"
KPI_PAKISTAN_CATEGORY_SHARE = "pakistan_category_share"
KPI_PAKISTAN_CATEGORY_BRAND_SHARE = "pakistan_category_brand_share"
KPI_CITY_STORE_SHARE = "city_store_share"
KPI_CITY_STORE_CATEGORY_BRAND_SHARE = "city_store_category_brand_share"
KPI_CATEGORY_BRAND_SIZE_SHARE = "category_brand_size_share"

ALL_KPIS = (
    KPI_CITY_VOLUME,
    KPI_CITY_CATEGORY_SHARE,
    KPI_CITY_CATEGORY_BRAND_SHARE,
    KPI_PAKISTAN_CATEGORY_SHARE,
    KPI_PAKISTAN_CATEGORY_BRAND_SHARE,
    KPI_CITY_STORE_SHARE,
    KPI_CITY_STORE_CATEGORY_BRAND_SHARE,
    KPI_CATEGORY_BRAND_SIZE_SHARE,
)

# Read-only MySQL source queries per KPI
_SQL_CITY_BASE = """
    SELECT
        rdi.city_id       AS rdi_city_id,
        r.store_branch_id AS receipt_branch_id,
        sb.city           AS branch_city,
        r.storeCity       AS receipt_store_city,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi
    LEFT JOIN receiptData rd ON rd.id = rdi.receipt_data_id
    LEFT JOIN receipts r ON r.id = COALESCE(rdi.receipt_id, rd.receipt_id)
    LEFT JOIN store_branches sb ON sb.id = r.store_branch_id;
"""

_SQL_CITY_CATEGORY = """
    SELECT
        rdi.city_id       AS rdi_city_id,
        r.store_branch_id AS receipt_branch_id,
        sb.city           AS branch_city,
        r.storeCity       AS receipt_store_city,
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi
    LEFT JOIN receiptData rd ON rd.id = rdi.receipt_data_id
    LEFT JOIN receipts r ON r.id = COALESCE(rdi.receipt_id, rd.receipt_id)
    LEFT JOIN store_branches sb ON sb.id = r.store_branch_id;
"""

_SQL_CITY_CATEGORY_BRAND = """
    SELECT
        rdi.city_id       AS rdi_city_id,
        r.store_branch_id AS receipt_branch_id,
        sb.city           AS branch_city,
        r.storeCity       AS receipt_store_city,
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.brand_name    AS brand_name,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi
    LEFT JOIN receiptData rd ON rd.id = rdi.receipt_data_id
    LEFT JOIN receipts r ON r.id = COALESCE(rdi.receipt_id, rd.receipt_id)
    LEFT JOIN store_branches sb ON sb.id = r.store_branch_id;
"""

_SQL_PAKISTAN_CATEGORY = """
    SELECT
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi;
"""

_SQL_PAKISTAN_CATEGORY_BRAND = """
    SELECT
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.brand_name    AS brand_name,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi;
"""

_SQL_CITY_STORE = """
    SELECT
        rdi.city_id       AS rdi_city_id,
        rdi.store_id      AS rdi_store_id,
        r.store_id        AS receipt_store_id,
        r.store_branch_id AS receipt_branch_id,
        sb.city           AS branch_city,
        r.storeCity       AS receipt_store_city,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi
    LEFT JOIN receiptData rd ON rd.id = rdi.receipt_data_id
    LEFT JOIN receipts r ON r.id = COALESCE(rdi.receipt_id, rd.receipt_id)
    LEFT JOIN store_branches sb ON sb.id = r.store_branch_id;
"""

_SQL_CITY_STORE_CATEGORY_BRAND = """
    SELECT
        rdi.city_id       AS rdi_city_id,
        rdi.store_id      AS rdi_store_id,
        r.store_id        AS receipt_store_id,
        r.store_branch_id AS receipt_branch_id,
        sb.city           AS branch_city,
        r.storeCity       AS receipt_store_city,
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.brand_name    AS brand_name,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi
    LEFT JOIN receiptData rd ON rd.id = rdi.receipt_data_id
    LEFT JOIN receipts r ON r.id = COALESCE(rdi.receipt_id, rd.receipt_id)
    LEFT JOIN store_branches sb ON sb.id = r.store_branch_id;
"""

_SQL_CATEGORY_BRAND_SIZE = """
    SELECT
        rdi.category_id   AS rdi_category_id,
        rdi.category_name AS category_name,
        rdi.brand_name    AS brand_name,
        rdi.size          AS raw_size,
        rdi.quantity      AS quantity,
        rdi.unit_price    AS unit_price,
        rdi.discount      AS discount,
        rdi.total_price   AS total_price
    FROM receiptDataItems rdi;
"""


@dataclass
class _Bucket:
    revenue: Decimal = Decimal("0")
    volume: Decimal = Decimal("0")


def _dec(val: Any, default: str = "0") -> Decimal:
    return Decimal(default) if val is None else Decimal(str(val))


def _safe_int(val: Any) -> int | None:
    if val is None:
        return None
    try:
        return int(str(val).strip())
    except (ValueError, TypeError):
        return None


def _pct(part: Decimal, total: Decimal) -> Decimal:
    if total <= 0:
        return Decimal("0.00")
    return ((part * Decimal("100")) / total).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _q2(val: Decimal) -> Decimal:
    return val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


@task(name="load-kpi-dimension-lookups")
def load_kpi_lookups_task() -> dict[str, dict[Any, Any]]:
    """Load dimension lookup maps from PostgreSQL for resolving dim_* IDs."""
    logger = get_run_logger()
    lookups: dict[str, dict[Any, Any]] = {}

    with get_postgres_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id, source_id, normalized_key FROM dim_city WHERE id > 0;")
            rows = cur.fetchall()
            lookups["city_by_source"] = {r[1]: r[0] for r in rows if r[1] is not None}
            lookups["city_by_key"] = {r[2]: r[0] for r in rows}

            cur.execute("SELECT id, source_id FROM dim_store WHERE id > 0 AND source_id IS NOT NULL;")
            lookups["store_by_source"] = {r[1]: r[0] for r in cur.fetchall()}

            cur.execute(
                "SELECT source_id, store_id, city_id FROM dim_store_branch WHERE source_id IS NOT NULL;"
            )
            lookups["branch_by_source"] = {r[0]: (r[1], r[2]) for r in cur.fetchall()}

            cur.execute("SELECT id, source_id, normalized_key FROM dim_category WHERE id > 0;")
            c_rows = cur.fetchall()
            lookups["cat_by_source"] = {r[1]: (r[0], r[2]) for r in c_rows if r[1] is not None}
            lookups["cat_by_key"] = {r[2]: r[0] for r in c_rows}

            cur.execute("SELECT id, normalized_key FROM dim_brand WHERE id > 0;")
            lookups["brand_by_key"] = {r[1]: r[0] for r in cur.fetchall()}

            cur.execute("SELECT id, normalized_key FROM dim_size WHERE id > 0;")
            lookups["size_by_key"] = {r[1]: r[0] for r in cur.fetchall()}

    logger.info(
        "KPI lookups ready: cities=%d, stores=%d, branches=%d, categories=%d, brands=%d, sizes=%d",
        len(lookups["city_by_key"]),
        len(lookups["store_by_source"]),
        len(lookups["branch_by_source"]),
        len(lookups["cat_by_key"]),
        len(lookups["brand_by_key"]),
        len(lookups["size_by_key"]),
    )
    return lookups


def _resolve_city_id(row: dict[str, Any], lookups: dict[str, dict[Any, Any]]) -> int:
    city_id = lookups["city_by_source"].get(row["rdi_city_id"])
    if city_id is None:
        br = lookups["branch_by_source"].get(row["receipt_branch_id"])
        if br and br[1] > 0:
            city_id = br[1]
    if city_id is None:
        c_key, _ = normalize_city(row["branch_city"] or row["receipt_store_city"])
        city_id = lookups["city_by_key"].get(c_key, UNKNOWN_ID)
    return city_id


def _resolve_store_id(row: dict[str, Any], lookups: dict[str, dict[Any, Any]]) -> int:
    store_id = lookups["store_by_source"].get(row["rdi_store_id"])
    if store_id is None:
        store_id = lookups["store_by_source"].get(row["receipt_store_id"])
    if store_id is None:
        br = lookups["branch_by_source"].get(row["receipt_branch_id"])
        if br and br[0] > 0:
            store_id = br[0]
    return store_id if store_id is not None else UNKNOWN_ID


def _resolve_category_id(row: dict[str, Any], lookups: dict[str, dict[Any, Any]]) -> int:
    cat_key, _ = normalize_category(row["category_name"])
    cat_src = _safe_int(row["rdi_category_id"])
    src_match = lookups["cat_by_source"].get(cat_src) if cat_src is not None else None
    # Guard against MySQL legacy placeholder category_id='1'
    if src_match is not None and (
        cat_src != 1 or not row["category_name"] or src_match[1] == cat_key
    ):
        return src_match[0]
    return lookups["cat_by_key"].get(cat_key, UNKNOWN_ID)


def _resolve_brand_id(row: dict[str, Any], lookups: dict[str, dict[Any, Any]]) -> int:
    brand_key, _, _ = normalize_brand(row["brand_name"])
    return lookups["brand_by_key"].get(brand_key, UNKNOWN_ID)


def _resolve_size_id(row: dict[str, Any], lookups: dict[str, dict[Any, Any]]) -> int:
    ps = parse_size(row["raw_size"])
    return lookups["size_by_key"].get(ps.normalized_key, UNKNOWN_ID)


def _extract_rev_and_vol(row: dict[str, Any]) -> tuple[Decimal, Decimal]:
    """Return (revenue, clean_unit_volume) for one MySQL receiptDataItems row."""
    qty = _dec(row["quantity"], "1")
    unit_price = _dec(row["unit_price"], "0")
    discount = _dec(row["discount"], "0")
    rev = _dec(row["total_price"], "0")
    eff_qty, _ = detect_qty_anomaly(qty, unit_price, discount, rev)
    return rev, eff_qty


def _save_kpi_slice_atomic(kpi_name: str, rows: list[tuple[Any, ...]]) -> int:
    """Atomically replace a single KPI's rows in fact_kpi and record status in etl_sync_state."""
    insert_sql = """
        INSERT INTO fact_kpi (
            kpi_name,
            city_id, store_id, master_category_id, super_category_id,
            category_id, brand_id, size_id,
            revenue, volume, share_pct, pakistan_share_pct
        ) VALUES %s;
    """
    try:
        with get_postgres_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM fact_kpi WHERE kpi_name = %s;", (kpi_name,))
            inserted = execute_values_upsert(conn, insert_sql, rows, page_size=1000)
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO etl_sync_state (entity_name, last_run_rows, last_run_status, last_run_at)
                    VALUES (%s, %s, 'success', NOW())
                    ON CONFLICT (entity_name) DO UPDATE SET
                        last_run_rows   = EXCLUDED.last_run_rows,
                        last_run_status = 'success',
                        last_run_at     = NOW();
                    """,
                    (f"kpi:{kpi_name}", inserted),
                )
        return inserted
    except Exception:
        try:
            with get_postgres_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO etl_sync_state (entity_name, last_run_status, last_run_at)
                        VALUES (%s, 'failed', NOW())
                        ON CONFLICT (entity_name) DO UPDATE SET
                            last_run_status = 'failed',
                            last_run_at     = NOW();
                        """,
                        (f"kpi:{kpi_name}",),
                    )
        except Exception:
            pass
        raise


def _compute_and_store_kpi(
    kpi_name: str,
    mysql_sql: str,
    key_fn: Callable[[dict[str, Any]], tuple[int, int, int, int, int, int, int]],
    parent_fn: Callable[[tuple[int, int, int, int, int, int, int]], Any] | None = None,
) -> dict[str, Any]:
    """Generic streaming KPI calculator & atomic writer into fact_kpi.

    - `key_fn(row)` returns 7-tuple of non-null dimension IDs:
      (city_id, store_id, master_cat_id, super_cat_id, category_id, brand_id, size_id)
    - `parent_fn(key)` returns the grouping key for local `share_pct` (None = Total Pakistan).
    """
    logger = get_run_logger()
    buckets: dict[tuple[int, int, int, int, int, int, int], _Bucket] = defaultdict(_Bucket)
    parent_totals: dict[Any, Decimal] = defaultdict(lambda: Decimal("0"))
    pakistan_rev = Decimal("0")
    source_rows = 0

    for batch in fetch_batches_readonly(mysql_sql):
        for r in batch:
            source_rows += 1
            dim_key = key_fn(r)
            rev, vol = _extract_rev_and_vol(r)
            buckets[dim_key].revenue += rev
            buckets[dim_key].volume += vol
            pakistan_rev += rev
            if parent_fn is not None:
                parent_totals[parent_fn(dim_key)] += rev

    payload: list[tuple[Any, ...]] = []
    for dim_key, b in buckets.items():
        city_id, store_id, mc_id, sc_id, cat_id, brand_id, size_id = dim_key
        denom = parent_totals[parent_fn(dim_key)] if parent_fn is not None else pakistan_rev
        payload.append(
            (
                kpi_name,
                city_id, store_id, mc_id, sc_id, cat_id, brand_id, size_id,
                _q2(b.revenue),
                _q2(b.volume),
                _pct(b.revenue, denom),
                _pct(b.revenue, pakistan_rev),
            )
        )

    saved = _save_kpi_slice_atomic(kpi_name, payload)
    logger.info(
        "KPI '%s' saved: %d rows into fact_kpi (MySQL items=%d, pakistan_revenue=%s).",
        kpi_name,
        saved,
        source_rows,
        _q2(pakistan_rev),
    )
    return {
        "kpi_name": kpi_name,
        "rows_saved": saved,
        "pakistan_revenue": float(_q2(pakistan_rev)),
    }


# KPI tasks

@task(name="kpi-city-volume", retries=2, retry_delay_seconds=5)
def run_city_volume_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 1: City-wise Volume & Share."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CITY_VOLUME,
        mysql_sql=_SQL_CITY_BASE,
        key_fn=lambda r: (
            _resolve_city_id(r, lookups),
            ALL_ID, ALL_ID, ALL_ID, ALL_ID, ALL_ID, ALL_ID,
        ),
        parent_fn=None,
    )


@task(name="kpi-city-category-share", retries=2, retry_delay_seconds=5)
def run_city_category_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 2: City-wise Category Share, Volume & Pakistan %."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CITY_CATEGORY_SHARE,
        mysql_sql=_SQL_CITY_CATEGORY,
        key_fn=lambda r: (
            _resolve_city_id(r, lookups),
            ALL_ID, ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            ALL_ID, ALL_ID,
        ),
        parent_fn=lambda k: k[0],  # Share % within each City
    )


@task(name="kpi-city-category-brand-share", retries=2, retry_delay_seconds=5)
def run_city_category_brand_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 3: City + Category-wise Brand Share, Volume & Pakistan %."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CITY_CATEGORY_BRAND_SHARE,
        mysql_sql=_SQL_CITY_CATEGORY_BRAND,
        key_fn=lambda r: (
            _resolve_city_id(r, lookups),
            ALL_ID, ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            _resolve_brand_id(r, lookups),
            ALL_ID,
        ),
        parent_fn=lambda k: (k[0], k[4]),  # Share % within City + Category
    )


@task(name="kpi-pakistan-category-share", retries=2, retry_delay_seconds=5)
def run_pakistan_category_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 4: All-Pakistan Top Categories Share & Volume."""
    return _compute_and_store_kpi(
        kpi_name=KPI_PAKISTAN_CATEGORY_SHARE,
        mysql_sql=_SQL_PAKISTAN_CATEGORY,
        key_fn=lambda r: (
            ALL_ID, ALL_ID, ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            ALL_ID, ALL_ID,
        ),
        parent_fn=None,  # Share % of Total Pakistan
    )


@task(name="kpi-pakistan-category-brand-share", retries=2, retry_delay_seconds=5)
def run_pakistan_category_brand_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 5: All-Pakistan Brand Market Share within Each Category."""
    return _compute_and_store_kpi(
        kpi_name=KPI_PAKISTAN_CATEGORY_BRAND_SHARE,
        mysql_sql=_SQL_PAKISTAN_CATEGORY_BRAND,
        key_fn=lambda r: (
            ALL_ID, ALL_ID, ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            _resolve_brand_id(r, lookups),
            ALL_ID,
        ),
        parent_fn=lambda k: k[4],  # Share % within National Category
    )


@task(name="kpi-city-store-share", retries=2, retry_delay_seconds=5)
def run_city_store_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 6: City-wise Retailer / Store Share & Volume."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CITY_STORE_SHARE,
        mysql_sql=_SQL_CITY_STORE,
        key_fn=lambda r: (
            _resolve_city_id(r, lookups),
            _resolve_store_id(r, lookups),
            ALL_ID, ALL_ID, ALL_ID, ALL_ID, ALL_ID,
        ),
        parent_fn=lambda k: k[0],  # Share % within City
    )


@task(name="kpi-city-store-category-brand-share", retries=2, retry_delay_seconds=5)
def run_city_store_category_brand_share_kpi_task(
    lookups: dict[str, dict[Any, Any]],
) -> dict[str, Any]:
    """KPI 7: City + Store + Category-wise Brand Market Share & Volume."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CITY_STORE_CATEGORY_BRAND_SHARE,
        mysql_sql=_SQL_CITY_STORE_CATEGORY_BRAND,
        key_fn=lambda r: (
            _resolve_city_id(r, lookups),
            _resolve_store_id(r, lookups),
            ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            _resolve_brand_id(r, lookups),
            ALL_ID,
        ),
        parent_fn=lambda k: (k[0], k[1], k[4]),  # Share % within City + Store + Category
    )


@task(name="kpi-category-brand-size-share", retries=2, retry_delay_seconds=5)
def run_category_brand_size_share_kpi_task(lookups: dict[str, dict[Any, Any]]) -> dict[str, Any]:
    """KPI 8: Pack-Size Mix (Share & Volume of each Size within Category + Brand)."""
    return _compute_and_store_kpi(
        kpi_name=KPI_CATEGORY_BRAND_SIZE_SHARE,
        mysql_sql=_SQL_CATEGORY_BRAND_SIZE,
        key_fn=lambda r: (
            ALL_ID, ALL_ID, ALL_ID, ALL_ID,
            _resolve_category_id(r, lookups),
            _resolve_brand_id(r, lookups),
            _resolve_size_id(r, lookups),
        ),
        parent_fn=lambda k: (k[4], k[5]),  # Share % within Category + Brand
    )


KPI_TASK_REGISTRY: dict[str, Callable[[dict[str, dict[Any, Any]]], dict[str, Any]]] = {
    KPI_CITY_VOLUME: run_city_volume_kpi_task,
    KPI_CITY_CATEGORY_SHARE: run_city_category_share_kpi_task,
    KPI_CITY_CATEGORY_BRAND_SHARE: run_city_category_brand_share_kpi_task,
    KPI_PAKISTAN_CATEGORY_SHARE: run_pakistan_category_share_kpi_task,
    KPI_PAKISTAN_CATEGORY_BRAND_SHARE: run_pakistan_category_brand_share_kpi_task,
    KPI_CITY_STORE_SHARE: run_city_store_share_kpi_task,
    KPI_CITY_STORE_CATEGORY_BRAND_SHARE: run_city_store_category_brand_share_kpi_task,
    KPI_CATEGORY_BRAND_SIZE_SHARE: run_category_brand_size_share_kpi_task,
}


@flow(name="sync-kpi-fact-flow")
def sync_kpi_fact_flow(kpis: list[str] | None = None) -> dict[str, Any]:
    """Run selected (or all) KPI tasks from MySQL into PostgreSQL fact_kpi."""
    logger = get_run_logger()
    selected = kpis or list(ALL_KPIS)

    unknown = [k for k in selected if k not in KPI_TASK_REGISTRY]
    if unknown:
        raise ValueError(f"Unknown KPI(s): {unknown}. Valid options: {list(ALL_KPIS)}")

    logger.info("Starting KPI Fact Sync Flow for %d KPI(s): %s", len(selected), selected)
    lookups = load_kpi_lookups_task()

    results = {}
    for kpi_name in selected:
        results[kpi_name] = KPI_TASK_REGISTRY[kpi_name](lookups)

    logger.info("KPI Fact Sync Flow complete: %s", results)
    return results
