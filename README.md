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
├── tests/           # Unit tests for normalizers and KPI calculations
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

### Run Tests

```bash
pytest
```

## KPI Definitions & Formulas

All KPIs are stored in `fact_kpi`. Unused dimensions use `0` (`All`) and missing values use `-1` (`Unknown`).

### Common Metrics

**Revenue:**

$$
\text{Revenue} = \sum \text{Total Price}
$$

**Volume:**

$$
\text{Volume} = \sum \text{Effective Quantity}
$$

If a row's `quantity * unit_price - discount` exceeds `2.5x total_price` (OCR outlier), `Effective Quantity` falls back to:

$$
\text{Effective Quantity} = \frac{\text{Total Price} + \text{Discount}}{\text{Unit Price}}
$$

**Pakistan Share (`pakistan_share_pct`, same for every KPI):**

$$
\text{Pakistan Share (\%)} = \frac{\text{Row Revenue}}{\text{Total Pakistan Revenue}} \times 100
$$

### KPI Formulas (`share_pct`)

#### 1. `city_volume` (`City`)
Each city's share of total Pakistan sales (e.g. Karachi's share of Pakistan).

$$
\text{City Share (\%)} = \frac{\text{City Revenue}}{\text{Total Pakistan Revenue}} \times 100
$$

#### 2. `city_category_share` (`City`, `Category`)
Each category's contribution inside a city (e.g. Cooking Oil's share of Karachi sales).

$$
\text{City Category Share (\%)} = \frac{\text{Category Revenue in City}}{\text{Total City Revenue}} \times 100
$$

#### 3. `city_category_brand_share` (`City`, `Category`, `Brand`)
Brand market share within a category in each city (e.g. National's share of Ketchup sales in Karachi).

$$
\text{City Brand Share (\%)} = \frac{\text{Brand Revenue in City and Category}}{\text{Total Category Revenue in City}} \times 100
$$

#### 4. `pakistan_category_share` (`Category`)
Top-selling categories across all of Pakistan (e.g. Cooking Oil's share of all Pakistan sales).

$$
\text{Pakistan Category Share (\%)} = \frac{\text{Total Category Revenue in Pakistan}}{\text{Total Pakistan Revenue}} \times 100
$$

#### 5. `pakistan_category_brand_share` (`Category`, `Brand`)
National brand market share inside each category (e.g. National's share of all Ketchup sales in Pakistan).

$$
\text{National Brand Share (\%)} = \frac{\text{Brand Revenue in Category}}{\text{Total Category Revenue in Pakistan}} \times 100
$$

#### 6. `city_store_share` (`City`, `Store`)
Retailer/store share inside each city (e.g. Imtiaz's share of Karachi sales).

$$
\text{City Store Share (\%)} = \frac{\text{Store Revenue in City}}{\text{Total City Revenue}} \times 100
$$

#### 7. `city_store_category_brand_share` (`City`, `Store`, `Category`, `Brand`)
Brand share inside a specific store and category (e.g. National's share of Ketchup sales inside Imtiaz Karachi).

$$
\text{Store Brand Share (\%)} = \frac{\text{Brand Revenue in City, Store and Category}}{\text{Total Category Revenue in City and Store}} \times 100
$$

#### 8. `category_brand_size_share` (`Category`, `Brand`, `Size`)
Pack-size mix for each brand inside a category (e.g. 50g pack's share of Shan Plain Spices sales).

$$
\text{Pack Size Share (\%)} = \frac{\text{Size Revenue for Brand and Category}}{\text{Total Brand Revenue in Category}} \times 100
$$
