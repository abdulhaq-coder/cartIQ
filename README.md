# CartIQ Analytics Pipeline

Prefect ETL pipeline that syncs dimension tables and pre-aggregated FMCG KPIs from MySQL (read-only) to PostgreSQL, with CLI query and Excel export utilities.

## Project Structure

```
.
├── config/          # Environment settings
├── db/              # MySQL (read-only) and PostgreSQL clients
├── sql/             # PostgreSQL star schema DDL
├── transforms/      # Text normalization, size parsing, quantity validation
├── flows/           # Prefect flows (schema, dimensions, KPIs, main pipeline)
├── kpis/            # Direct PostgreSQL KPI query helpers
├── run_kpi.py       # CLI to inspect KPIs from PostgreSQL
└── export_excel.py  # Multi-sheet Excel report generator
```

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env
```

Update `.env` with your MySQL and PostgreSQL credentials.

## Usage

### Run Pipeline

```bash
# Sync dimensions and compute all KPIs
python -m flows.main_pipeline

# Force full scan of derived dimensions
python -m flows.main_pipeline --full-dims

# Refresh KPIs only (skip dimension sync)
python -m flows.main_pipeline --skip-dims

# Run a single KPI
python -m flows.main_pipeline --skip-dims --kpi city_volume
```

### Query KPIs

```bash
python run_kpi.py --kpi city_volume
python run_kpi.py --kpi city_category_share --city Karachi --limit 15
python run_kpi.py --kpi city_category_brand_share --city Karachi --category Ketchup
python run_kpi.py --kpi pakistan_category_share --limit 15
python run_kpi.py --kpi pakistan_category_brand_share --category Ketchup
python run_kpi.py --kpi city_store_share --city Karachi
python run_kpi.py --kpi city_store_category_brand_share --city Karachi --store Imtiaz --category Ketchup
python run_kpi.py --kpi category_brand_size_share --category Spices --brand Shan
```

### Export Excel Report

```bash
python export_excel.py
# Output: exports/cartiq_kpi_report.xlsx
```

## KPI Reference

All KPIs are written to `fact_kpi` using `0` for `All` and `-1` for `Unknown`:

| `kpi_name` | Grain |
| :--- | :--- |
| `city_volume` | City |
| `city_category_share` | City, Category |
| `city_category_brand_share` | City, Category, Brand |
| `pakistan_category_share` | Category |
| `pakistan_category_brand_share` | Category, Brand |
| `city_store_share` | City, Store |
| `city_store_category_brand_share` | City, Store, Category, Brand |
| `category_brand_size_share` | Category, Brand, Size |
