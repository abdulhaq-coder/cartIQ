"""PostgreSQL query helpers for fact_kpi."""

from typing import Any

from psycopg2.extras import RealDictCursor

from db import get_postgres_connection
from transforms import normalize_city


def _serialize(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {"kpi_name": row["kpi_name"]}
    for id_col, name_col in (
        ("city_id", "city_name"),
        ("store_id", "store_name"),
        ("category_id", "category_name"),
        ("brand_id", "brand_name"),
        ("size_id", "size_name"),
    ):
        if id_col in row:
            out[id_col] = int(row[id_col])
            out[name_col] = row.get(name_col)

    out.update(
        {
            "revenue": float(row["revenue"] or 0),
            "volume": float(row["volume"] or 0),
            "share_pct": float(row["share_pct"] or 0),
            "pakistan_share_pct": float(row["pakistan_share_pct"] or 0),
            "calculated_at": str(row["calculated_at"]),
        }
    )
    return out


def _run_query(sql: str, params: list[Any]) -> list[dict[str, Any]]:
    with get_postgres_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql, params)
            return [_serialize(dict(r)) for r in cur.fetchall()]


def get_city_volume(city: str | None = None) -> list[dict[str, Any]]:
    """KPI 1: City-wise Volume & Share."""
    sql = """
        SELECT
            f.kpi_name, f.city_id, c.name AS city_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_city c ON c.id = f.city_id
        WHERE f.kpi_name = 'city_volume'
    """
    params: list[Any] = []
    if city:
        _, canonical = normalize_city(city)
        sql += " AND LOWER(c.name) = LOWER(%s)"
        params.append(canonical)
    sql += " ORDER BY f.revenue DESC;"
    return _run_query(sql, params)


def get_city_category_share(
    city: str | None = None,
    category: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 2: City-wise Category Share, Volume & Pakistan %."""
    sql = """
        SELECT
            f.kpi_name, f.city_id, c.name AS city_name,
            f.category_id, cat.name AS category_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_city c ON c.id = f.city_id
        JOIN dim_category cat ON cat.id = f.category_id
        WHERE f.kpi_name = 'city_category_share'
    """
    params: list[Any] = []
    if city:
        _, canonical = normalize_city(city)
        sql += " AND LOWER(c.name) = LOWER(%s)"
        params.append(canonical)
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    sql += " ORDER BY c.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_city_category_brand_share(
    city: str | None = None,
    category: str | None = None,
    brand: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 3: City + Category-wise Brand Share, Volume & Pakistan %."""
    sql = """
        SELECT
            f.kpi_name, f.city_id, c.name AS city_name,
            f.category_id, cat.name AS category_name,
            f.brand_id, b.name AS brand_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_city c ON c.id = f.city_id
        JOIN dim_category cat ON cat.id = f.category_id
        JOIN dim_brand b ON b.id = f.brand_id
        WHERE f.kpi_name = 'city_category_brand_share'
    """
    params: list[Any] = []
    if city:
        _, canonical = normalize_city(city)
        sql += " AND LOWER(c.name) = LOWER(%s)"
        params.append(canonical)
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    if brand:
        sql += " AND b.name ILIKE %s"
        params.append(f"%{brand.strip()}%")
    sql += " ORDER BY c.name ASC, cat.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_pakistan_category_share(
    category: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 4: All-Pakistan Top Categories Share & Volume."""
    sql = """
        SELECT
            f.kpi_name, f.category_id, cat.name AS category_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_category cat ON cat.id = f.category_id
        WHERE f.kpi_name = 'pakistan_category_share'
    """
    params: list[Any] = []
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    sql += " ORDER BY f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_pakistan_category_brand_share(
    category: str | None = None,
    brand: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 5: All-Pakistan Brand Market Share within Each Category."""
    sql = """
        SELECT
            f.kpi_name, f.category_id, cat.name AS category_name,
            f.brand_id, b.name AS brand_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_category cat ON cat.id = f.category_id
        JOIN dim_brand b ON b.id = f.brand_id
        WHERE f.kpi_name = 'pakistan_category_brand_share'
    """
    params: list[Any] = []
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    if brand:
        sql += " AND b.name ILIKE %s"
        params.append(f"%{brand.strip()}%")
    sql += " ORDER BY cat.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_city_store_share(
    city: str | None = None,
    store: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 6: City-wise Retailer / Store Dominance."""
    sql = """
        SELECT
            f.kpi_name, f.city_id, c.name AS city_name,
            f.store_id, st.name AS store_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_city c ON c.id = f.city_id
        JOIN dim_store st ON st.id = f.store_id
        WHERE f.kpi_name = 'city_store_share'
    """
    params: list[Any] = []
    if city:
        _, canonical = normalize_city(city)
        sql += " AND LOWER(c.name) = LOWER(%s)"
        params.append(canonical)
    if store:
        sql += " AND st.name ILIKE %s"
        params.append(f"%{store.strip()}%")
    sql += " ORDER BY c.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_city_store_category_brand_share(
    city: str | None = None,
    store: str | None = None,
    category: str | None = None,
    brand: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 7: City + Store + Category-wise Brand Market Share."""
    sql = """
        SELECT
            f.kpi_name, f.city_id, c.name AS city_name,
            f.store_id, st.name AS store_name,
            f.category_id, cat.name AS category_name,
            f.brand_id, b.name AS brand_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_city c ON c.id = f.city_id
        JOIN dim_store st ON st.id = f.store_id
        JOIN dim_category cat ON cat.id = f.category_id
        JOIN dim_brand b ON b.id = f.brand_id
        WHERE f.kpi_name = 'city_store_category_brand_share'
    """
    params: list[Any] = []
    if city:
        _, canonical = normalize_city(city)
        sql += " AND LOWER(c.name) = LOWER(%s)"
        params.append(canonical)
    if store:
        sql += " AND st.name ILIKE %s"
        params.append(f"%{store.strip()}%")
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    if brand:
        sql += " AND b.name ILIKE %s"
        params.append(f"%{brand.strip()}%")
    sql += " ORDER BY c.name ASC, st.name ASC, cat.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)


def get_category_brand_size_share(
    category: str | None = None,
    brand: str | None = None,
    size: str | None = None,
    limit: int = 50,
) -> list[dict[str, Any]]:
    """KPI 8: Pack-Size Mix within Category + Brand."""
    sql = """
        SELECT
            f.kpi_name, f.category_id, cat.name AS category_name,
            f.brand_id, b.name AS brand_name,
            f.size_id, sz.name AS size_name,
            f.revenue, f.volume, f.share_pct, f.pakistan_share_pct, f.calculated_at
        FROM fact_kpi f
        JOIN dim_category cat ON cat.id = f.category_id
        JOIN dim_brand b ON b.id = f.brand_id
        JOIN dim_size sz ON sz.id = f.size_id
        WHERE f.kpi_name = 'category_brand_size_share'
    """
    params: list[Any] = []
    if category:
        sql += " AND cat.name ILIKE %s"
        params.append(f"%{category.strip()}%")
    if brand:
        sql += " AND b.name ILIKE %s"
        params.append(f"%{brand.strip()}%")
    if size:
        sql += " AND sz.name ILIKE %s"
        params.append(f"%{size.strip()}%")
    sql += " ORDER BY cat.name ASC, b.name ASC, f.revenue DESC LIMIT %s;"
    params.append(limit)
    return _run_query(sql, params)
