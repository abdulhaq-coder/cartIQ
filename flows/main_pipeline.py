import argparse
from typing import Any

from prefect import flow, get_run_logger

from flows.dimension_sync_flow import sync_dimensions_flow
from flows.kpi_fact_flow import ALL_KPIS, sync_kpi_fact_flow
from flows.schema_flow import init_warehouse_schema_task


@flow(name="cartiq-kpi-pipeline")
def cartiq_kpi_pipeline(
    sync_dimensions: bool = True,
    full_dim_scan: bool = False,
    kpis: list[str] | None = None,
) -> dict[str, Any]:
    """Run schema initialization, dimension sync, and KPI computation flows."""
    logger = get_run_logger()
    logger.info(
        "Starting CartIQ KPI Pipeline (sync_dimensions=%s, kpis=%s)",
        sync_dimensions,
        kpis or list(ALL_KPIS),
    )

    schema_name = init_warehouse_schema_task()
    dim_counts = sync_dimensions_flow(full_scan=full_dim_scan) if sync_dimensions else {}
    kpi_results = sync_kpi_fact_flow(kpis=kpis)

    logger.info("CartIQ KPI Pipeline finished cleanly.")
    return {
        "schema": schema_name,
        "dimensions": dim_counts,
        "kpis": kpi_results,
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run CartIQ Prefect Dimension & KPI Fact Pipeline")
    parser.add_argument(
        "--skip-dims",
        action="store_true",
        help="Skip daily dimension sync and only refresh KPIs in fact_kpi",
    )
    parser.add_argument(
        "--full-dims",
        action="store_true",
        help="Force full scan when syncing derived dimensions",
    )
    parser.add_argument(
        "--kpi",
        action="append",
        choices=list(ALL_KPIS),
        help="Run specific KPI(s) only (can be passed multiple times). Default: all KPIs.",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    cartiq_kpi_pipeline(
        sync_dimensions=not args.skip_dims,
        full_dim_scan=args.full_dims,
        kpis=args.kpi,
    )
