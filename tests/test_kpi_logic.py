from decimal import Decimal
import logging

from flows import kpi_fact_flow as kff


def _sample_lookups():
    return {
        "city_by_source": {10: 1},
        "city_by_key": {"karachi": 1, "lahore": 2},
        "store_by_source": {100: 5},
        "branch_by_source": {500: (5, 1)},
        "cat_by_source": {1: (11, "beverages"), 20: (12, "ketchup")},
        "cat_by_key": {"beverages": 11, "ketchup": 12, "cooking oil": 13},
        "brand_by_key": {"national": 21, "shan": 22},
        "size_by_key": {"500g": 31, "1kg": 32},
    }


def test_pct_and_rounding():
    assert kff._pct(Decimal("1"), Decimal("3")) == Decimal("33.33")
    assert kff._pct(Decimal("2"), Decimal("3")) == Decimal("66.67")
    assert kff._pct(Decimal("50"), Decimal("0")) == Decimal("0.00")
    assert kff._q2(Decimal("12.345")) == Decimal("12.35")


def test_dimension_resolvers():
    lookups = _sample_lookups()

    # City: source_id -> branch fallback -> text fallback -> Unknown
    assert kff._resolve_city_id(
        {"rdi_city_id": 10, "receipt_branch_id": None, "branch_city": None, "receipt_store_city": None},
        lookups,
    ) == 1
    assert kff._resolve_city_id(
        {"rdi_city_id": None, "receipt_branch_id": 500, "branch_city": None, "receipt_store_city": None},
        lookups,
    ) == 1
    assert kff._resolve_city_id(
        {"rdi_city_id": None, "receipt_branch_id": None, "branch_city": "LHR", "receipt_store_city": None},
        lookups,
    ) == 2
    assert kff._resolve_city_id(
        {"rdi_city_id": None, "receipt_branch_id": None, "branch_city": "Nowhere", "receipt_store_city": None},
        lookups,
    ) == kff.UNKNOWN_ID

    # Store: rdi_store_id -> receipt_store_id -> branch fallback -> Unknown
    assert kff._resolve_store_id(
        {"rdi_store_id": None, "receipt_store_id": None, "receipt_branch_id": 500},
        lookups,
    ) == 5
    assert kff._resolve_store_id(
        {"rdi_store_id": None, "receipt_store_id": None, "receipt_branch_id": 999},
        lookups,
    ) == kff.UNKNOWN_ID

    # Category: legacy placeholder category_id='1' should fall back to category_name
    assert kff._resolve_category_id(
        {"rdi_category_id": "1", "category_name": "Cooking Oil"},
        lookups,
    ) == 13
    assert kff._resolve_category_id(
        {"rdi_category_id": "20", "category_name": "Ketchup"},
        lookups,
    ) == 12

    # Brand & Size
    assert kff._resolve_brand_id({"brand_name": "National"}, lookups) == 21
    assert kff._resolve_brand_id({"brand_name": "UnknownBrand"}, lookups) == kff.UNKNOWN_ID
    assert kff._resolve_size_id({"raw_size": "500gm"}, lookups) == 31
    assert kff._resolve_size_id({"raw_size": "1000g"}, lookups) == 32


def test_compute_kpi_city_volume(monkeypatch):
    lookups = _sample_lookups()
    sample_rows = [
        {
            "rdi_city_id": None,
            "receipt_branch_id": None,
            "branch_city": "Karachi",
            "receipt_store_city": None,
            "quantity": 2,
            "unit_price": 300,
            "discount": 0,
            "total_price": 600,
        },
        {
            "rdi_city_id": None,
            "receipt_branch_id": None,
            "branch_city": "LHR",
            "receipt_store_city": None,
            "quantity": 4000,  # OCR anomaly -> effective qty = 2
            "unit_price": 200,
            "discount": 0,
            "total_price": 400,
        },
    ]

    captured = {}

    def fake_save(kpi_name, payload):
        captured["kpi_name"] = kpi_name
        captured["payload"] = payload
        return len(payload)

    monkeypatch.setattr(kff, "get_run_logger", lambda: logging.getLogger("test"))
    monkeypatch.setattr(kff, "fetch_batches_readonly", lambda _sql: iter([sample_rows]))
    monkeypatch.setattr(kff, "_save_kpi_slice_atomic", fake_save)

    res = kff._compute_and_store_kpi(
        kpi_name=kff.KPI_CITY_VOLUME,
        mysql_sql="SELECT 1",
        key_fn=lambda r: (kff._resolve_city_id(r, lookups), 0, 0, 0, 0, 0, 0),
        parent_fn=None,
    )

    assert res == {
        "kpi_name": "city_volume",
        "rows_saved": 2,
        "pakistan_revenue": 1000.0,
    }
    by_city = {row[1]: row for row in captured["payload"]}
    # Karachi: 600 / 1000 = 60%, volume = 2
    assert by_city[1][8:] == (Decimal("600.00"), Decimal("2.00"), Decimal("60.00"), Decimal("60.00"))
    # Lahore: 400 / 1000 = 40%, OCR outlier corrected to volume = 2
    assert by_city[2][8:] == (Decimal("400.00"), Decimal("2.00"), Decimal("40.00"), Decimal("40.00"))


def test_compute_kpi_local_and_pakistan_share(monkeypatch):
    lookups = _sample_lookups()
    sample_rows = [
        {
            "rdi_city_id": 10,
            "receipt_branch_id": None,
            "branch_city": None,
            "receipt_store_city": None,
            "rdi_category_id": "1",
            "category_name": "Cooking Oil",
            "quantity": 1,
            "unit_price": 300,
            "discount": 0,
            "total_price": 300,
        },
        {
            "rdi_city_id": 10,
            "receipt_branch_id": None,
            "branch_city": None,
            "receipt_store_city": None,
            "rdi_category_id": "20",
            "category_name": "Ketchup",
            "quantity": 1,
            "unit_price": 100,
            "discount": 0,
            "total_price": 100,
        },
        {
            "rdi_city_id": None,
            "receipt_branch_id": None,
            "branch_city": "Lahore",
            "receipt_store_city": None,
            "rdi_category_id": "20",
            "category_name": "Ketchup",
            "quantity": 3,
            "unit_price": 200,
            "discount": 0,
            "total_price": 600,
        },
    ]

    captured = {}
    monkeypatch.setattr(kff, "get_run_logger", lambda: logging.getLogger("test"))
    monkeypatch.setattr(kff, "fetch_batches_readonly", lambda _sql: iter([sample_rows]))
    monkeypatch.setattr(
        kff,
        "_save_kpi_slice_atomic",
        lambda name, payload: (captured.update({"payload": payload}) or len(payload)),
    )

    kff._compute_and_store_kpi(
        kpi_name=kff.KPI_CITY_CATEGORY_SHARE,
        mysql_sql="SELECT 1",
        key_fn=lambda r: (
            kff._resolve_city_id(r, lookups),
            0,
            0,
            0,
            kff._resolve_category_id(r, lookups),
            0,
            0,
        ),
        parent_fn=lambda k: k[0],
    )

    by_pair = {(row[1], row[5]): row for row in captured["payload"]}
    # Karachi total = 400, Pakistan total = 1000
    # Karachi + Cooking Oil: 300/400 = 75% city share, 300/1000 = 30% Pakistan share
    assert by_pair[(1, 13)][8:] == (Decimal("300.00"), Decimal("1.00"), Decimal("75.00"), Decimal("30.00"))
    # Karachi + Ketchup: 100/400 = 25% city share, 100/1000 = 10% Pakistan share
    assert by_pair[(1, 12)][8:] == (Decimal("100.00"), Decimal("1.00"), Decimal("25.00"), Decimal("10.00"))
    # Lahore + Ketchup: 600/600 = 100% city share, 600/1000 = 60% Pakistan share
    assert by_pair[(2, 12)][8:] == (Decimal("600.00"), Decimal("3.00"), Decimal("100.00"), Decimal("60.00"))
