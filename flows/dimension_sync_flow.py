from datetime import datetime, timedelta
from typing import Any

from prefect import flow, get_run_logger, task
from psycopg2 import sql

from db import execute_values_upsert, fetch_all_readonly, get_postgres_connection
from transforms import (
    UNKNOWN_KEY,
    normalize_brand,
    normalize_category,
    normalize_city,
    normalize_simple_key,
    parse_size,
)

DIM_ENTITY_NAME = "dimensions"
WATERMARK_LOOKBACK_MINUTES = 15


def _fetch_lookup_map(conn, table: str, key_col: str, val_col: str = "id") -> dict[Any, int]:
    stmt = sql.SQL("SELECT {}, {} FROM {} WHERE {} IS NOT NULL;").format(
        sql.Identifier(key_col),
        sql.Identifier(val_col),
        sql.Identifier(table),
        sql.Identifier(key_col),
    )
    with conn.cursor() as cur:
        cur.execute(stmt)
        return {row[0]: row[1] for row in cur.fetchall()}


def _handle_renamed_source_ids(
    conn, table: str, source_to_new_key: dict[int, str]
) -> None:
    """Prevent UniqueViolation on source_id if a MySQL master record was renamed."""
    if not source_to_new_key:
        return

    with conn.cursor() as cur:
        cur.execute(
            sql.SQL("SELECT source_id, normalized_key FROM {} WHERE source_id IS NOT NULL;").format(
                sql.Identifier(table)
            )
        )
        existing_by_source = {row[0]: row[1] for row in cur.fetchall()}

        cur.execute(sql.SQL("SELECT normalized_key FROM {};").format(sql.Identifier(table)))
        existing_keys = {row[0] for row in cur.fetchall()}

        for src_id, new_key in source_to_new_key.items():
            old_key = existing_by_source.get(src_id)
            if old_key is None or old_key == new_key:
                continue
            if new_key not in existing_keys:
                cur.execute(
                    sql.SQL("UPDATE {} SET normalized_key = %s, updated_at = NOW() WHERE source_id = %s;").format(
                        sql.Identifier(table)
                    ),
                    (new_key, src_id),
                )
                existing_keys.add(new_key)
            else:
                # Target normalized_key already exists; detach old source_id so upsert can reattach cleanly
                cur.execute(
                    sql.SQL("UPDATE {} SET source_id = NULL, updated_at = NOW() WHERE source_id = %s;").format(
                        sql.Identifier(table)
                    ),
                    (src_id,),
                )


@task(name="get-dimension-watermark")
def get_dimension_watermark_task(full_scan: bool = False) -> datetime | None:
    logger = get_run_logger()
    if full_scan:
        logger.info("Full dimension scan requested.")
        return None

    with get_postgres_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT last_synced_updated_at
                FROM etl_sync_state
                WHERE entity_name = %s AND last_run_status = 'success';
                """,
                (DIM_ENTITY_NAME,),
            )
            row = cur.fetchone()

    if not row or row[0] is None:
        logger.info("No previous dimension watermark; scanning all derived records.")
        return None

    since_dt = row[0] - timedelta(minutes=WATERMARK_LOOKBACK_MINUTES)
    logger.info("Incremental dimension watermark (with %dm overlap): %s", WATERMARK_LOOKBACK_MINUTES, since_dt)
    return since_dt


@task(name="sync-master-categories", retries=2, retry_delay_seconds=5)
def sync_master_categories_task() -> int:
    logger = get_run_logger()
    rows = fetch_all_readonly(
        "SELECT id, name, isActive FROM master_categories ORDER BY id;"
    )
    if not rows:
        logger.info("master_categories is empty in MySQL; skipping.")
        return 0

    dedup: dict[str, tuple[Any, ...]] = {}
    src_to_key: dict[int, str] = {}
    for r in rows:
        norm_key, display = normalize_simple_key(r["name"])
        if norm_key == UNKNOWN_KEY:
            continue
        dedup[norm_key] = (r["id"], norm_key, display, bool(r["isActive"]))
        src_to_key[int(r["id"])] = norm_key

    query = """
        INSERT INTO dim_master_category (source_id, normalized_key, name, is_active)
        VALUES %s
        ON CONFLICT (normalized_key) DO UPDATE SET
            source_id  = COALESCE(EXCLUDED.source_id, dim_master_category.source_id),
            name       = EXCLUDED.name,
            is_active  = EXCLUDED.is_active,
            updated_at = NOW();
    """
    with get_postgres_connection() as conn:
        _handle_renamed_source_ids(conn, "dim_master_category", src_to_key)
        count = execute_values_upsert(conn, query, list(dedup.values()))

    logger.info("Synced %d rows into dim_master_category.", count)
    return count


@task(name="sync-super-categories", retries=2, retry_delay_seconds=5)
def sync_super_categories_task() -> int:
    logger = get_run_logger()
    rows = fetch_all_readonly(
        "SELECT id, name, masterCategoryId, isActive FROM super_categories ORDER BY id;"
    )
    if not rows:
        logger.info("super_categories is empty in MySQL; skipping.")
        return 0

    with get_postgres_connection() as conn:
        mc_map = _fetch_lookup_map(conn, "dim_master_category", "source_id")
        dedup: dict[str, tuple[Any, ...]] = {}
        src_to_key: dict[int, str] = {}
        for r in rows:
            norm_key, display = normalize_simple_key(r["name"])
            if norm_key == UNKNOWN_KEY:
                continue
            mc_id = mc_map.get(r["masterCategoryId"], -1)
            dedup[norm_key] = (r["id"], mc_id, norm_key, display, bool(r["isActive"]))
            src_to_key[int(r["id"])] = norm_key

        _handle_renamed_source_ids(conn, "dim_super_category", src_to_key)
        query = """
            INSERT INTO dim_super_category (source_id, master_category_id, normalized_key, name, is_active)
            VALUES %s
            ON CONFLICT (normalized_key) DO UPDATE SET
                source_id          = COALESCE(EXCLUDED.source_id, dim_super_category.source_id),
                master_category_id = EXCLUDED.master_category_id,
                name               = EXCLUDED.name,
                is_active          = EXCLUDED.is_active,
                updated_at         = NOW();
        """
        count = execute_values_upsert(conn, query, list(dedup.values()))

    logger.info("Synced %d rows into dim_super_category.", count)
    return count


def _reconcile_dim_cities(conn) -> int:
    """Merge stale dim_city rows whose name now resolves to a canonical city."""
    merged = 0
    with conn.cursor() as cur:
        cur.execute("SELECT id, source_id, normalized_key, name FROM dim_city WHERE id > 0 ORDER BY id;")
        rows = cur.fetchall()
        key_to_row = {r[2]: (r[0], r[1]) for r in rows}

        for row_id, src_id, norm_key, name in rows:
            canon_key, canon_name = normalize_city(name)
            if canon_key == UNKNOWN_KEY or canon_key == norm_key:
                continue

            target = key_to_row.get(canon_key)
            if target is not None and target[0] != row_id:
                target_id, target_src_id = target
                cur.execute(
                    "UPDATE dim_store_branch SET city_id = %s, updated_at = NOW() WHERE city_id = %s;",
                    (target_id, row_id),
                )
                cur.execute("DELETE FROM fact_kpi WHERE city_id = %s;", (row_id,))
                cur.execute("DELETE FROM dim_city WHERE id = %s;", (row_id,))
                if src_id is not None and target_src_id is None:
                    cur.execute(
                        "UPDATE dim_city SET source_id = %s, updated_at = NOW() WHERE id = %s;",
                        (src_id, target_id),
                    )
                    key_to_row[canon_key] = (target_id, src_id)
                key_to_row.pop(norm_key, None)
                merged += 1
            elif target is None:
                cur.execute(
                    "UPDATE dim_city SET normalized_key = %s, name = %s, updated_at = NOW() WHERE id = %s;",
                    (canon_key, canon_name, row_id),
                )
                key_to_row.pop(norm_key, None)
                key_to_row[canon_key] = (row_id, src_id)
                merged += 1
    return merged


@task(name="sync-cities", retries=2, retry_delay_seconds=5)
def sync_cities_task() -> int:
    """Hybrid sync: MySQL cities (when populated) + normalized cities from branches/receipts."""
    logger = get_run_logger()

    master_cities = fetch_all_readonly("SELECT id, name, state, isActive FROM cities ORDER BY id;")
    derived_rows = fetch_all_readonly(
        """
        SELECT DISTINCT city AS raw_city FROM store_branches WHERE city IS NOT NULL AND TRIM(city) != ''
        UNION
        SELECT DISTINCT storeCity AS raw_city FROM receipts WHERE storeCity IS NOT NULL AND TRIM(storeCity) != ''
        """
    )

    dedup: dict[str, tuple[Any, ...]] = {}
    src_to_key: dict[int, str] = {}

    for r in derived_rows:
        norm_key, display = normalize_city(r["raw_city"])
        if norm_key == UNKNOWN_KEY:
            continue
        dedup.setdefault(norm_key, (None, norm_key, display, None, True))

    for r in master_cities:
        norm_key, display = normalize_city(r["name"])
        if norm_key == UNKNOWN_KEY:
            continue
        dedup[norm_key] = (r["id"], norm_key, display, r.get("state"), bool(r["isActive"]))
        src_to_key[int(r["id"])] = norm_key

    if not dedup:
        logger.info("No cities found to sync.")
        return 0

    query = """
        INSERT INTO dim_city (source_id, normalized_key, name, state, is_active)
        VALUES %s
        ON CONFLICT (normalized_key) DO UPDATE SET
            source_id  = COALESCE(EXCLUDED.source_id, dim_city.source_id),
            name       = EXCLUDED.name,
            state      = COALESCE(EXCLUDED.state, dim_city.state),
            is_active  = EXCLUDED.is_active,
            updated_at = NOW();
    """
    with get_postgres_connection() as conn:
        _handle_renamed_source_ids(conn, "dim_city", src_to_key)
        count = execute_values_upsert(conn, query, list(dedup.values()))
        merged = _reconcile_dim_cities(conn)

    if merged:
        logger.info("Reconciled %d stale dim_city row(s) into canonical cities.", merged)
    logger.info(
        "Synced %d normalized cities into dim_city (master=%d, derived_raw=%d).",
        count,
        len(master_cities),
        len(derived_rows),
    )
    return count


@task(name="sync-stores", retries=2, retry_delay_seconds=5)
def sync_stores_task() -> int:
    logger = get_run_logger()
    rows = fetch_all_readonly("SELECT id, title, status FROM stores ORDER BY id;")
    if not rows:
        logger.info("stores table is empty in MySQL; skipping.")
        return 0

    payload = []
    for r in rows:
        norm_key, display = normalize_simple_key(r["title"])
        if norm_key == UNKNOWN_KEY:
            display = f"Store #{r['id']}"
            norm_key = f"store_{r['id']}"
        payload.append((r["id"], norm_key, display, r["status"]))

    query = """
        INSERT INTO dim_store (source_id, normalized_key, name, status)
        VALUES %s
        ON CONFLICT (source_id) DO UPDATE SET
            normalized_key = EXCLUDED.normalized_key,
            name           = EXCLUDED.name,
            status         = EXCLUDED.status,
            updated_at     = NOW();
    """
    with get_postgres_connection() as conn:
        count = execute_values_upsert(conn, query, payload)

    logger.info("Synced %d rows into dim_store.", count)
    return count


@task(name="sync-store-branches", retries=2, retry_delay_seconds=5)
def sync_store_branches_task() -> int:
    logger = get_run_logger()
    rows = fetch_all_readonly(
        """
        SELECT id, store_id, title, city, address, latitude, longitude, status
        FROM store_branches
        ORDER BY id;
        """
    )
    if not rows:
        logger.info("store_branches is empty in MySQL; skipping.")
        return 0

    with get_postgres_connection() as conn:
        store_map = _fetch_lookup_map(conn, "dim_store", "source_id")
        city_map = _fetch_lookup_map(conn, "dim_city", "normalized_key")

        payload = []
        for r in rows:
            store_id = store_map.get(r["store_id"], -1)
            city_key, _ = normalize_city(r["city"])
            city_id = city_map.get(city_key, -1)
            name = (r["title"] or "").strip() or f"Branch #{r['id']}"
            payload.append(
                (
                    r["id"],
                    store_id,
                    city_id,
                    name[:500],
                    r["address"],
                    r["latitude"],
                    r["longitude"],
                    r["status"],
                )
            )

        query = """
            INSERT INTO dim_store_branch (
                source_id, store_id, city_id, name, address, latitude, longitude, status
            ) VALUES %s
            ON CONFLICT (source_id) DO UPDATE SET
                store_id   = EXCLUDED.store_id,
                city_id    = EXCLUDED.city_id,
                name       = EXCLUDED.name,
                address    = EXCLUDED.address,
                latitude   = EXCLUDED.latitude,
                longitude  = EXCLUDED.longitude,
                status     = EXCLUDED.status,
                updated_at = NOW();
        """
        count = execute_values_upsert(conn, query, payload)

    logger.info("Synced %d rows into dim_store_branch.", count)
    return count


@task(name="sync-categories", retries=2, retry_delay_seconds=5)
def sync_categories_task(since_dt: datetime | None = None) -> int:
    """Hybrid sync: MySQL categories (when populated) + incremental receiptDataItems.category_name."""
    logger = get_run_logger()
    master_cats = fetch_all_readonly(
        """
        SELECT c.id, c.name, c.superCategoryId, sc.masterCategoryId, c.isActive
        FROM categories c
        LEFT JOIN super_categories sc ON sc.id = c.superCategoryId
        ORDER BY c.id;
        """
    )
    if since_dt is not None:
        derived_cats = fetch_all_readonly(
            """
            SELECT DISTINCT category_name
            FROM receiptDataItems
            WHERE updated_at >= %s
              AND category_name IS NOT NULL AND TRIM(category_name) != '';
            """,
            (since_dt,),
        )
    else:
        derived_cats = fetch_all_readonly(
            """
            SELECT DISTINCT category_name
            FROM receiptDataItems
            WHERE category_name IS NOT NULL AND TRIM(category_name) != '';
            """
        )

    with get_postgres_connection() as conn:
        sc_map = _fetch_lookup_map(conn, "dim_super_category", "source_id")
        mc_map = _fetch_lookup_map(conn, "dim_master_category", "source_id")

        dedup: dict[str, tuple[Any, ...]] = {}
        src_to_key: dict[int, str] = {}
        for r in derived_cats:
            norm_key, display = normalize_category(r["category_name"])
            if norm_key == UNKNOWN_KEY:
                continue
            dedup.setdefault(norm_key, (None, -1, -1, norm_key, display, True))

        for r in master_cats:
            norm_key, display = normalize_category(r["name"])
            if norm_key == UNKNOWN_KEY:
                continue
            sc_id = sc_map.get(r["superCategoryId"], -1)
            mc_id = mc_map.get(r["masterCategoryId"], -1)
            dedup[norm_key] = (r["id"], sc_id, mc_id, norm_key, display, bool(r["isActive"]))
            src_to_key[int(r["id"])] = norm_key

        if not dedup:
            logger.info("No new categories found to sync.")
            return 0

        _handle_renamed_source_ids(conn, "dim_category", src_to_key)
        query = """
            INSERT INTO dim_category (
                source_id, super_category_id, master_category_id, normalized_key, name, is_active
            ) VALUES %s
            ON CONFLICT (normalized_key) DO UPDATE SET
                source_id          = COALESCE(EXCLUDED.source_id, dim_category.source_id),
                super_category_id  = CASE WHEN EXCLUDED.super_category_id > 0 THEN EXCLUDED.super_category_id ELSE dim_category.super_category_id END,
                master_category_id = CASE WHEN EXCLUDED.master_category_id > 0 THEN EXCLUDED.master_category_id ELSE dim_category.master_category_id END,
                name               = EXCLUDED.name,
                is_active          = EXCLUDED.is_active,
                updated_at         = NOW();
        """
        count = execute_values_upsert(conn, query, list(dedup.values()))

    logger.info(
        "Synced %d categories into dim_category (master=%d, derived=%d).",
        count,
        len(master_cats),
        len(derived_cats),
    )
    return count


@task(name="sync-brands", retries=2, retry_delay_seconds=5)
def sync_brands_task(since_dt: datetime | None = None) -> int:
    """Hybrid sync: MySQL brands (when populated) + incremental normalized receiptDataItems.brand_name."""
    logger = get_run_logger()
    master_brands = fetch_all_readonly("SELECT id, name, isActive FROM brands ORDER BY id;")

    if since_dt is not None:
        derived_brands = fetch_all_readonly(
            """
            SELECT brand_name, COUNT(*) AS freq
            FROM receiptDataItems
            WHERE updated_at >= %s
              AND brand_name IS NOT NULL AND TRIM(brand_name) != ''
            GROUP BY brand_name
            ORDER BY freq DESC;
            """,
            (since_dt,),
        )
    else:
        derived_brands = fetch_all_readonly(
            """
            SELECT brand_name, COUNT(*) AS freq
            FROM receiptDataItems
            WHERE brand_name IS NOT NULL AND TRIM(brand_name) != ''
            GROUP BY brand_name
            ORDER BY freq DESC;
            """
        )

    dedup: dict[str, tuple[Any, ...]] = {}
    src_to_key: dict[int, str] = {}
    for r in derived_brands:
        norm_key, display, is_unbranded = normalize_brand(r["brand_name"])
        if norm_key == UNKNOWN_KEY:
            continue
        dedup.setdefault(norm_key, (None, norm_key, display, is_unbranded, True))

    for r in master_brands:
        norm_key, display, is_unbranded = normalize_brand(r["name"])
        if norm_key == UNKNOWN_KEY:
            continue
        dedup[norm_key] = (r["id"], norm_key, display, is_unbranded, bool(r["isActive"]))
        src_to_key[int(r["id"])] = norm_key

    if not dedup:
        logger.info("No new brands found to sync.")
        return 0

    query = """
        INSERT INTO dim_brand (source_id, normalized_key, name, is_unbranded, is_active)
        VALUES %s
        ON CONFLICT (normalized_key) DO UPDATE SET
            source_id    = COALESCE(EXCLUDED.source_id, dim_brand.source_id),
            name         = EXCLUDED.name,
            is_unbranded = EXCLUDED.is_unbranded,
            is_active    = EXCLUDED.is_active,
            updated_at   = NOW();
    """
    with get_postgres_connection() as conn:
        _handle_renamed_source_ids(conn, "dim_brand", src_to_key)
        count = execute_values_upsert(conn, query, list(dedup.values()))

    logger.info(
        "Synced %d canonical brands into dim_brand (master=%d, derived_raw=%d).",
        count,
        len(master_brands),
        len(derived_brands),
    )
    return count


@task(name="sync-sizes", retries=2, retry_delay_seconds=5)
def sync_sizes_task(since_dt: datetime | None = None) -> int:
    """Hybrid sync: MySQL sizes (when populated) + incremental parsed receiptDataItems.size."""
    logger = get_run_logger()
    master_sizes = fetch_all_readonly("SELECT id, name, isActive FROM sizes ORDER BY id;")

    if since_dt is not None:
        derived_sizes = fetch_all_readonly(
            """
            SELECT DISTINCT size
            FROM receiptDataItems
            WHERE updated_at >= %s
              AND size IS NOT NULL AND TRIM(size) != '';
            """,
            (since_dt,),
        )
    else:
        derived_sizes = fetch_all_readonly(
            """
            SELECT DISTINCT size
            FROM receiptDataItems
            WHERE size IS NOT NULL AND TRIM(size) != '';
            """
        )

    dedup: dict[str, tuple[Any, ...]] = {}
    src_to_key: dict[int, str] = {}
    for r in derived_sizes:
        ps = parse_size(r["size"])
        if ps.normalized_key == UNKNOWN_KEY:
            continue
        dedup.setdefault(
            ps.normalized_key,
            (None, ps.normalized_key, ps.display_name, ps.unit_type, ps.numeric_value, ps.unit, ps.base_kg_or_l, True),
        )

    for r in master_sizes:
        ps = parse_size(r["name"])
        if ps.normalized_key == UNKNOWN_KEY:
            continue
        dedup[ps.normalized_key] = (
            r["id"],
            ps.normalized_key,
            ps.display_name,
            ps.unit_type,
            ps.numeric_value,
            ps.unit,
            ps.base_kg_or_l,
            bool(r["isActive"]),
        )
        src_to_key[int(r["id"])] = ps.normalized_key

    if not dedup:
        logger.info("No new sizes found to sync.")
        return 0

    query = """
        INSERT INTO dim_size (
            source_id, normalized_key, name, unit_type, numeric_value, unit, base_kg_or_l, is_active
        ) VALUES %s
        ON CONFLICT (normalized_key) DO UPDATE SET
            source_id     = COALESCE(EXCLUDED.source_id, dim_size.source_id),
            name          = EXCLUDED.name,
            unit_type     = EXCLUDED.unit_type,
            numeric_value = EXCLUDED.numeric_value,
            unit          = EXCLUDED.unit,
            base_kg_or_l  = EXCLUDED.base_kg_or_l,
            is_active     = EXCLUDED.is_active,
            updated_at    = NOW();
    """
    with get_postgres_connection() as conn:
        _handle_renamed_source_ids(conn, "dim_size", src_to_key)
        count = execute_values_upsert(conn, query, list(dedup.values()))

    logger.info(
        "Synced %d standardized sizes into dim_size (master=%d, derived_raw=%d).",
        count,
        len(master_sizes),
        len(derived_sizes),
    )
    return count


@task(name="record-dimension-sync-state")
def record_dimension_sync_state_task(total_synced: int, max_rdi_updated_at: datetime | None) -> None:
    logger = get_run_logger()
    with get_postgres_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO etl_sync_state (
                    entity_name, last_synced_updated_at, last_run_rows, last_run_status, last_run_at
                ) VALUES (%s, %s, %s, 'success', NOW())
                ON CONFLICT (entity_name) DO UPDATE SET
                    last_synced_updated_at = COALESCE(EXCLUDED.last_synced_updated_at, etl_sync_state.last_synced_updated_at),
                    last_run_rows          = EXCLUDED.last_run_rows,
                    last_run_status        = EXCLUDED.last_run_status,
                    last_run_at            = NOW();
                """,
                (DIM_ENTITY_NAME, max_rdi_updated_at, total_synced),
            )
    logger.info("Dimension sync state updated (total_records=%d, watermark=%s).", total_synced, max_rdi_updated_at)


@flow(name="sync-dimensions-flow")
def sync_dimensions_flow(full_scan: bool = False) -> dict[str, int]:
    """Sync all Dimension tables from MySQL (read-only) to PostgreSQL in dependency order."""
    logger = get_run_logger()
    logger.info("Starting Dimension Sync Flow (full_scan=%s)...", full_scan)

    since_dt = get_dimension_watermark_task(full_scan=full_scan)
    max_rdi_row = fetch_all_readonly("SELECT MAX(updated_at) AS max_upd FROM receiptDataItems;")[0]
    max_rdi_updated_at = max_rdi_row["max_upd"]

    counts = {
        "dim_master_category": sync_master_categories_task(),
        "dim_super_category": sync_super_categories_task(),
        "dim_city": sync_cities_task(),
        "dim_store": sync_stores_task(),
        "dim_store_branch": sync_store_branches_task(),
        "dim_category": sync_categories_task(since_dt=since_dt),
        "dim_brand": sync_brands_task(since_dt=since_dt),
        "dim_size": sync_sizes_task(since_dt=since_dt),
    }

    total = sum(counts.values())
    record_dimension_sync_state_task(total, max_rdi_updated_at)
    logger.info("Dimension Sync Flow complete: %s", counts)
    return counts
