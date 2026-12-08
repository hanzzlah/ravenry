# Ravenry

End-to-end e-commerce and supply chain data engineering platform built on **Databricks Free Edition (Serverless Compute)**, **Unity Catalog**, **Databricks Asset Bundles (DABs)**, **Supabase PostgreSQL**, **Aiven Apache Kafka**, and **Power BI**.

---

## Architecture

Ravenry implements a three-layer Medallion architecture orchestrated as a 12-task Serverless DAG (`resources/pipeline_job.yml`):

### 1. Bronze Layer (`*_bronze`)
Raw ingestion preserving every source record alongside `_ingested_at` and `_source_file` audit columns:
- **`inventory_raw`**: Auto Loader (`cloudFiles`) streaming ingestion from Unity Catalog Volume `raw_landing/inventory`.
- **`orders_raw`**: JDBC batch ingestion from Supabase `public.orders`.
- **`clickstream_raw`**: Spark Structured Streaming (`trigger(availableNow=True)`) from the Aiven Kafka `clickstream` topic using SSL PEM certificates.

### 2. Silver Layer (`*_silver`) & Quarantine
Schema enforcement, deduplication via window functions, and automated data quality routing:
- **`orders_silver` & `orders_quarantine`**: Validates customer email, positive order amount, valid order status (`CREATED`, `PAID`, `PACKED`, `SHIPPED`, `DELIVERED`), and known SKUs; deduplicates by `order_id`.
- **`clickstream_silver` & `clickstream_quarantine`**: Parses raw JSON payloads, validates SKUs and event types (`page_view`, `add_to_cart`, `checkout_start`), and deduplicates by `event_id`.
- **`inventory_silver` & `inventory_quarantine`**: Casts integer metrics, validates warehouse codes and non-negative quantities, and deduplicates by `(sku, warehouse)`.

### 3. Gold Layer (`*_gold`)
Analytics-ready business marts and data quality observability tables:
- **`sku_performance_gold`**: Joins orders, clickstream funnel events, and inventory levels per SKU to compute gross revenue, `view_to_order_rate`, and `stock_health` (`CRITICAL`, `LOW`, `HEALTHY`).
- **`customer_360_gold`**: Cross-channel customer profile combining order spend, paid orders, clickstream engagement, and customer tier (`VIP`, `BUYER`, `BROWSER`).
- **`warehouse_risk_gold`**: Aggregates active SKUs, total stock, delayed shipments, and operational `risk_level` (`HIGH`, `MEDIUM`, `LOW`) per warehouse.
- **`daily_revenue_trend_gold`**: Aggregates daily gross revenue and order volume by `order_date` for time-series trend reporting.
- **`clickstream_funnel_gold`**: Summarizes event counts and unique users across ordered funnel stages (`page_view` -> `add_to_cart` -> `checkout_start`).
- **`dq_quarantine_summary_gold`**: Consolidates rejected records across all quarantine tables grouped by source table and `_quarantine_reason`.

---

## Power BI Dashboard

The Gold marts connect directly to a 2-page Power BI report (`dashboard/ravenry_dashboard.pbix`):

### Page 1: Executive & Supply Chain
- **KPIs & Slicers**: Executive revenue and order summary cards paired with `Warehouse` and `Stock Health` dropdown filters.
- **Revenue & Operations**: `Daily Gross Revenue Trend` line chart, `Gross Revenue by SKU` breakdown, and `Warehouse Stock vs. Delayed Shipments` comparison.

![Executive & Supply Chain Dashboard](dashboard/page1_executive.png)

### Page 2: Customer & Data Quality
- **Conversion & Retention**: `Clickstream Conversion Funnel` ordered by funnel stage, `Avg Customer Spend` KPI card, customer tier distribution donut chart, and a Top-N `Top Customers by Spend` table.
- **Pipeline Observability**: Live `Quarantine Summary` table tracking rejected Silver records by source table and failure reason.

![Customer & Data Quality Dashboard](dashboard/page2_customer_dq.png)

---

## Repository Layout

```text
ravenry/
├── .github/workflows/      # CI/CD pipeline (pytest, bundle validate, prod deploy)
├── certs/                  # Local Aiven SSL certificates (gitignored)
├── dashboard/              # Power BI report (.pbix) and exported page screenshots
├── generators/             # Synthetic data generators for Supabase, Kafka, and Volumes
├── jobs/                   # Serverless PySpark job entrypoints
├── resources/              # DABs YAML configs (schemas.yml, pipeline_job.yml)
├── scripts/                # One-time operational scripts (setup_secrets.py)
├── src/ravenry/            # Core Python package built into a wheel (.whl)
├── tests/                  # Unit test suite (pytest)
├── databricks.yml          # Root Databricks Asset Bundle configuration
└── pyproject.toml          # Package metadata and dependencies
```

---

## Setup & Execution

### 1. Local Environment & Tests
Create a virtual environment, install the package in editable mode with dev dependencies, and run the test suite:

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -e ".[dev]"
pytest
```

### 2. Environment Variables & Certificates
Create a `.env` file in the project root (never committed to Git):

```env
DATABRICKS_HOST=https://<your-workspace-instance>.cloud.databricks.com
DATABRICKS_TOKEN=<your-databricks-pat>
DATABRICKS_VOLUME_PATH=/Volumes/ravenry_dev/<your_bronze_schema>/raw_landing
SUPABASE_DB_URL=postgresql://<user>:<password>@<host>:5432/postgres
AIVEN_BOOTSTRAP_SERVER=<host>:<port>
```

Place your Aiven Kafka SSL files inside `certs/`:
- `certs/ca.pem`
- `certs/service.cert`
- `certs/service.key`

### 3. Configure Databricks Secrets (One-Time Setup)
Run the setup script to create the `ravenry` secret scope and upload your database URI, Kafka broker URL, and SSL certificates:

```bash
python scripts/setup_secrets.py
```

### 4. Deploy & Seed Source Systems (`dev`)
Deploy the Unity Catalog schemas, volumes, and workflow job, then populate the three upstream sources:

```bash
databricks bundle deploy
python generators/generate_all.py
```

### 5. Run the Unified Medallion Pipeline
Trigger the full 12-task Bronze -> Silver -> Gold DAG on Databricks Serverless:

```bash
databricks bundle run ravenry_medallion_pipeline
```

---

## CI/CD

Pushing to `main` triggers the GitHub Actions workflow, which:
1. Runs `pytest` across all unit tests.
2. Validates `databricks.yml` and resource definitions via `databricks bundle validate`.
3. Builds the `ravenry` Python wheel and deploys schemas, volumes, and `ravenry-medallion-pipeline` to the `prod` target (`ravenry_prod`).