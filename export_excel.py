"""Export fact_kpi rows with dimension names to a multi-sheet Excel workbook."""

import argparse
from pathlib import Path
from typing import Any

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from psycopg2.extras import RealDictCursor

from db import get_postgres_connection

DEFAULT_OUTPUT = Path(__file__).resolve().parent / "exports" / "cartiq_kpi_report.xlsx"

_HEADER_FILL = PatternFill(start_color="1F4E78", end_color="1F4E78", fill_type="solid")
_HEADER_FONT = Font(name="Calibri", size=11, bold=True, color="FFFFFF")
_TOTAL_FILL = PatternFill(start_color="D9E1F2", end_color="D9E1F2", fill_type="solid")
_TOTAL_FONT = Font(name="Calibri", size=11, bold=True, color="000000")
_ZEBRA_FILL = PatternFill(start_color="F7FAFC", end_color="F7FAFC", fill_type="solid")
_DATA_FONT = Font(name="Calibri", size=10, color="111111")
_THIN_BORDER = Border(
    left=Side(style="thin", color="D9E1F2"),
    right=Side(style="thin", color="D9E1F2"),
    top=Side(style="thin", color="D9E1F2"),
    bottom=Side(style="thin", color="D9E1F2"),
)


def _fetch_all_fact_rows() -> list[dict[str, Any]]:
    """Fetch fact_kpi joined with dimension tables."""
    sql = """
        SELECT
            f.kpi_name,
            c.name   AS city,
            st.name  AS store,
            cat.name AS category,
            b.name   AS brand,
            sz.name  AS size,
            f.revenue,
            f.volume,
            f.share_pct,
            f.pakistan_share_pct
        FROM fact_kpi f
        JOIN dim_city c       ON c.id   = f.city_id
        JOIN dim_store st     ON st.id  = f.store_id
        JOIN dim_category cat ON cat.id = f.category_id
        JOIN dim_brand b      ON b.id   = f.brand_id
        JOIN dim_size sz      ON sz.id  = f.size_id
        ORDER BY
            CASE f.kpi_name
                WHEN 'city_volume'                     THEN 1
                WHEN 'city_category_share'             THEN 2
                WHEN 'city_category_brand_share'       THEN 3
                WHEN 'pakistan_category_share'         THEN 4
                WHEN 'pakistan_category_brand_share'   THEN 5
                WHEN 'city_store_share'                THEN 6
                WHEN 'city_store_category_brand_share' THEN 7
                WHEN 'category_brand_size_share'       THEN 8
                ELSE 9
            END,
            c.name ASC,
            st.name ASC,
            cat.name ASC,
            f.revenue DESC;
    """
    with get_postgres_connection() as conn:
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(sql)
            return [dict(r) for r in cur.fetchall()]


def _write_sheet(
    ws,
    headers: list[str],
    rows: list[list[Any]],
    col_formats: dict[int, str],
    add_total_row: bool = False,
    sum_cols: tuple[int, ...] = (),
) -> None:
    """Populate and style one worksheet with frozen header, AutoFilter, and clean number formats."""
    ws.append(headers)
    for col_idx in range(1, len(headers) + 1):
        cell = ws.cell(row=1, column=col_idx)
        cell.fill = _HEADER_FILL
        cell.font = _HEADER_FONT
        cell.alignment = Alignment(horizontal="center", vertical="center")
        cell.border = _THIN_BORDER
    ws.row_dimensions[1].height = 24

    for r_idx, row_vals in enumerate(rows, start=2):
        ws.append(row_vals)
        is_zebra = (r_idx % 2 == 1)
        for c_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=r_idx, column=c_idx)
            cell.font = _DATA_FONT
            cell.border = _THIN_BORDER
            if is_zebra:
                cell.fill = _ZEBRA_FILL
            if c_idx in col_formats:
                cell.number_format = col_formats[c_idx]
                cell.alignment = Alignment(horizontal="right", vertical="center")
            else:
                cell.alignment = Alignment(horizontal="left", vertical="center")

    last_data_row = len(rows) + 1

    if rows:
        end_col_letter = get_column_letter(len(headers))
        ws.auto_filter.ref = f"A1:{end_col_letter}{last_data_row}"

    if add_total_row and rows:
        total_row_idx = last_data_row + 1
        ws.cell(row=total_row_idx, column=1, value="Total")
        for c_idx in range(1, len(headers) + 1):
            cell = ws.cell(row=total_row_idx, column=c_idx)
            cell.fill = _TOTAL_FILL
            cell.font = _TOTAL_FONT
            cell.border = _THIN_BORDER
            if c_idx in sum_cols:
                col_ltr = get_column_letter(c_idx)
                cell.value = f"=SUM({col_ltr}2:{col_ltr}{last_data_row})"
                cell.number_format = col_formats.get(c_idx, "#,##0.00")
                cell.alignment = Alignment(horizontal="right", vertical="center")
            else:
                cell.alignment = Alignment(horizontal="left", vertical="center")
        ws.row_dimensions[total_row_idx].height = 22

    ws.freeze_panes = "A2"

    for c_idx, header in enumerate(headers, start=1):
        max_len = len(str(header))
        for r_idx in range(2, min(last_data_row + 1, 500)):
            val = ws.cell(row=r_idx, column=c_idx).value
            if val is not None:
                text_len = len(f"{val:,.2f}") if isinstance(val, (int, float)) else len(str(val))
                if text_len > max_len:
                    max_len = text_len
        ws.column_dimensions[get_column_letter(c_idx)].width = min(max(max_len + 4, 13), 42)


def _metric_vals(r: dict[str, Any]) -> list[float]:
    return [
        float(r["revenue"]),
        float(r["volume"]),
        float(r["share_pct"]) / 100.0,
        float(r["pakistan_share_pct"]) / 100.0,
    ]


def _metric_formats(start_col: int) -> dict[int, str]:
    return {
        start_col: "#,##0.00",
        start_col + 1: "#,##0.00",
        start_col + 2: "0.00%",
        start_col + 3: "0.00%",
    }


def export_kpi_excel(output_path: Path = DEFAULT_OUTPUT) -> dict[str, Any]:
    """Generate formatted multi-sheet Excel report for all 8 KPIs from PostgreSQL fact_kpi."""
    all_rows = _fetch_all_fact_rows()

    by_kpi: dict[str, list[dict[str, Any]]] = {}
    for r in all_rows:
        by_kpi.setdefault(r["kpi_name"], []).append(r)

    city_vol_rows = sorted(by_kpi.get("city_volume", []), key=lambda r: float(r["revenue"]), reverse=True)
    city_rank = {r["city"]: idx for idx, r in enumerate(city_vol_rows)}

    pak_cat_rows = sorted(
        by_kpi.get("pakistan_category_share", []), key=lambda r: float(r["revenue"]), reverse=True
    )
    cat_rank = {r["category"]: idx for idx, r in enumerate(pak_cat_rows)}

    # Sheet definitions (titles kept <= 31 chars for Excel compatibility)
    kpi_sheet_specs: list[dict[str, Any]] = [
        {
            "title": "City Volume",
            "headers": ["City", "Revenue (PKR)", "Volume", "Share %", "Pakistan Share %"],
            "rows": [[r["city"], *_metric_vals(r)] for r in city_vol_rows],
            "metric_start": 2,
            "add_total": True,
        },
        {
            "title": "City Category Share",
            "headers": ["City", "Category", "Revenue (PKR)", "Volume", "City Share %", "Pakistan Share %"],
            "rows": [
                [r["city"], r["category"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("city_category_share", []),
                    key=lambda r: (city_rank.get(r["city"], 999), -float(r["revenue"])),
                )
            ],
            "metric_start": 3,
            "add_total": False,
        },
        {
            "title": "City Category Brand Share",
            "headers": [
                "City", "Category", "Brand", "Revenue (PKR)", "Volume", "Category Share %", "Pakistan Share %",
            ],
            "rows": [
                [r["city"], r["category"], r["brand"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("city_category_brand_share", []),
                    key=lambda r: (city_rank.get(r["city"], 999), r["category"], -float(r["revenue"])),
                )
            ],
            "metric_start": 4,
            "add_total": False,
        },
        {
            "title": "Pakistan Category Share",
            "headers": ["Category", "Revenue (PKR)", "Volume", "Share %", "Pakistan Share %"],
            "rows": [[r["category"], *_metric_vals(r)] for r in pak_cat_rows],
            "metric_start": 2,
            "add_total": True,
        },
        {
            "title": "Pakistan Cat Brand Share",
            "headers": ["Category", "Brand", "Revenue (PKR)", "Volume", "Category Share %", "Pakistan Share %"],
            "rows": [
                [r["category"], r["brand"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("pakistan_category_brand_share", []),
                    key=lambda r: (cat_rank.get(r["category"], 999), -float(r["revenue"])),
                )
            ],
            "metric_start": 3,
            "add_total": False,
        },
        {
            "title": "City Store Share",
            "headers": ["City", "Store", "Revenue (PKR)", "Volume", "City Share %", "Pakistan Share %"],
            "rows": [
                [r["city"], r["store"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("city_store_share", []),
                    key=lambda r: (city_rank.get(r["city"], 999), -float(r["revenue"])),
                )
            ],
            "metric_start": 3,
            "add_total": False,
        },
        {
            "title": "Store Cat Brand Share",
            "headers": [
                "City", "Store", "Category", "Brand", "Revenue (PKR)", "Volume", "Store Cat Share %", "Pakistan Share %",
            ],
            "rows": [
                [r["city"], r["store"], r["category"], r["brand"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("city_store_category_brand_share", []),
                    key=lambda r: (
                        city_rank.get(r["city"], 999),
                        r["store"],
                        r["category"],
                        -float(r["revenue"]),
                    ),
                )
            ],
            "metric_start": 5,
            "add_total": False,
        },
        {
            "title": "Category Brand Size Share",
            "headers": [
                "Category", "Brand", "Size", "Revenue (PKR)", "Volume", "Size Share %", "Pakistan Share %",
            ],
            "rows": [
                [r["category"], r["brand"], r["size"], *_metric_vals(r)]
                for r in sorted(
                    by_kpi.get("category_brand_size_share", []),
                    key=lambda r: (cat_rank.get(r["category"], 999), r["brand"], -float(r["revenue"])),
                )
            ],
            "metric_start": 4,
            "add_total": False,
        },
        {
            "title": "All Fact Data",
            "headers": [
                "KPI Name", "City", "Store", "Category", "Brand", "Size",
                "Revenue (PKR)", "Volume", "Share %", "Pakistan Share %",
            ],
            "rows": [
                [
                    r["kpi_name"], r["city"], r["store"], r["category"], r["brand"], r["size"],
                    *_metric_vals(r),
                ]
                for r in all_rows
            ],
            "metric_start": 7,
            "add_total": False,
        },
    ]

    wb = Workbook()
    sheet_counts: dict[str, int] = {}

    for idx, spec in enumerate(kpi_sheet_specs):
        ws = wb.active if idx == 0 else wb.create_sheet()
        ws.title = spec["title"]
        ms = spec["metric_start"]
        _write_sheet(
            ws,
            headers=spec["headers"],
            rows=spec["rows"],
            col_formats=_metric_formats(ms),
            add_total_row=spec["add_total"],
            sum_cols=(ms, ms + 1, ms + 2, ms + 3) if spec["add_total"] else (),
        )
        sheet_counts[spec["title"]] = len(spec["rows"])

    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_path)

    return {"output_path": str(output_path), "sheets": sheet_counts}


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Export PostgreSQL fact_kpi (all 8 KPIs) to a formatted Excel workbook"
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Output .xlsx file path (default: {DEFAULT_OUTPUT})",
    )
    args = parser.parse_args()
    summary = export_kpi_excel(args.output)
    print(f"Excel exported successfully: {summary['output_path']}")
    for sheet, cnt in summary["sheets"].items():
        print(f"  - {sheet}: {cnt} rows")


if __name__ == "__main__":
    main()
