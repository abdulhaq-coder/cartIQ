"""CLI utility to query pre-aggregated KPIs from PostgreSQL."""

import argparse
import json
import time

from kpis import (
    get_category_brand_size_share,
    get_city_category_brand_share,
    get_city_category_share,
    get_city_store_category_brand_share,
    get_city_store_share,
    get_city_volume,
    get_pakistan_category_brand_share,
    get_pakistan_category_share,
)

KPI_COLUMNS: dict[str, tuple[list[tuple[str, str, int]], str]] = {
    "city_volume": (
        [("city_name", "City", 16)],
        "Share %",
    ),
    "city_category_share": (
        [("city_name", "City", 13), ("category_name", "Category", 26)],
        "City Shr%",
    ),
    "city_category_brand_share": (
        [("city_name", "City", 12), ("category_name", "Category", 24), ("brand_name", "Brand", 18)],
        "Cat Shr%",
    ),
    "pakistan_category_share": (
        [("category_name", "Category", 28)],
        "Share %",
    ),
    "pakistan_category_brand_share": (
        [("category_name", "Category", 26), ("brand_name", "Brand", 20)],
        "Cat Shr%",
    ),
    "city_store_share": (
        [("city_name", "City", 14), ("store_name", "Store", 26)],
        "City Shr%",
    ),
    "city_store_category_brand_share": (
        [
            ("city_name", "City", 11),
            ("store_name", "Store", 18),
            ("category_name", "Category", 22),
            ("brand_name", "Brand", 16),
        ],
        "Store Shr%",
    ),
    "category_brand_size_share": (
        [("category_name", "Category", 24), ("brand_name", "Brand", 18), ("size_name", "Size", 14)],
        "Size Shr%",
    ),
}


def _print_rows(kpi: str, rows: list[dict]) -> None:
    if not rows:
        print("No KPI rows found matching your filters.")
        return

    dim_cols, share_label = KPI_COLUMNS[kpi]
    header_parts = [f"{label:<{w}}" for _, label, w in dim_cols]
    header_parts.append(f"{'Revenue (PKR)':>14} {'Volume':>10} {share_label:>10} {'Pakistan %':>11}")
    header = " ".join(header_parts)
    print(header)
    print("-" * len(header))

    for r in rows:
        parts = [f"{str(r.get(key, ''))[: w - 1]:<{w}}" for key, _, w in dim_cols]
        parts.append(
            f"{r['revenue']:>14,.2f} {r['volume']:>10,.2f} "
            f"{r['share_pct']:>9.2f}% {r['pakistan_share_pct']:>10.2f}%"
        )
        print(" ".join(parts))


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Query pre-calculated KPIs directly from PostgreSQL fact_kpi"
    )
    parser.add_argument(
        "--kpi",
        default="city_volume",
        choices=list(KPI_COLUMNS.keys()),
        help="Which KPI to query (default: city_volume)",
    )
    parser.add_argument("--city", default=None, help="Filter by city (e.g. Karachi)")
    parser.add_argument("--store", default=None, help="Filter by store (e.g. Imtiaz)")
    parser.add_argument("--category", default=None, help="Filter by category (e.g. Ketchup)")
    parser.add_argument("--brand", default=None, help="Filter by brand (e.g. National)")
    parser.add_argument("--size", default=None, help="Filter by pack size (e.g. 100g)")
    parser.add_argument("--limit", type=int, default=20, help="Max rows to return (default: 20)")
    parser.add_argument("--json", action="store_true", help="Print JSON output")
    args = parser.parse_args()

    t0 = time.perf_counter()
    if args.kpi == "city_volume":
        rows = get_city_volume(city=args.city)
    elif args.kpi == "city_category_share":
        rows = get_city_category_share(city=args.city, category=args.category, limit=args.limit)
    elif args.kpi == "city_category_brand_share":
        rows = get_city_category_brand_share(
            city=args.city, category=args.category, brand=args.brand, limit=args.limit
        )
    elif args.kpi == "pakistan_category_share":
        rows = get_pakistan_category_share(category=args.category, limit=args.limit)
    elif args.kpi == "pakistan_category_brand_share":
        rows = get_pakistan_category_brand_share(
            category=args.category, brand=args.brand, limit=args.limit
        )
    elif args.kpi == "city_store_share":
        rows = get_city_store_share(city=args.city, store=args.store, limit=args.limit)
    elif args.kpi == "city_store_category_brand_share":
        rows = get_city_store_category_brand_share(
            city=args.city,
            store=args.store,
            category=args.category,
            brand=args.brand,
            limit=args.limit,
        )
    else:
        rows = get_category_brand_size_share(
            category=args.category, brand=args.brand, size=args.size, limit=args.limit
        )
    elapsed_ms = (time.perf_counter() - t0) * 1000

    if args.json:
        print(json.dumps({"kpi": args.kpi, "elapsed_ms": round(elapsed_ms, 2), "data": rows}, indent=2))
    else:
        print(f"\n=== KPI: {args.kpi} (PostgreSQL direct in {elapsed_ms:.1f} ms) ===\n")
        _print_rows(args.kpi, rows)
        print()


if __name__ == "__main__":
    main()
