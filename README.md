# FMCG Sales Analytics Lakehouse & Executive BI Pipeline

An end-to-end data engineering and analytics solution implementing a **Medallion Architecture (Bronze → Silver → Gold)** on Databricks Delta Lake, with idempotent incremental loading, monthly fact reconciliation against a parent enterprise model, and an interactive Power BI executive dashboard.

This repository models a common real-world scenario in FMCG distribution: a subsidiary ("Sports Bar") ingests its own daily order/customer/product/pricing data, cleans and conforms it to a shared dimensional model, and periodically reconciles it into a **parent enterprise fact table** that holds sales at monthly grain.

---

## Table of Contents

- [Executive BI Dashboard](#executive-bi-dashboard)
- [Business Problem & Key Objectives](#business-problem--key-objectives)
- [Lakehouse Architecture & Data Flow](#lakehouse-architecture--data-flow)
- [Data Model](#data-model)
- [Pipeline Walkthrough](#pipeline-walkthrough)
  - [1. Customer Dimension](#1-customer-dimension--1_customer_data_processingpy)
  - [2. Product Dimension](#2-product-dimension--2_products_data_processingpy)
  - [3. Pricing Dimension](#3-pricing-dimension--3_pricing_data_processingpy)
  - [4. Date Dimension](#4-date-dimension--dim_date_table_creationpy)
  - [5. Orders Fact — Full Load](#5-orders-fact--full-load--1_full_load_factpy)
  - [6. Orders Fact — Incremental Load](#6-orders-fact--incremental-load--2_incremental_load_factpy)
  - [7. Denormalized Reporting View](#7-denormalized-reporting-view--sql)
- [Databricks Workflow Orchestration](#databricks-workflow-orchestration)
- [Power BI Interactive Analytics](#power-bi-interactive-analytics)
- [Repository Structure](#repository-structure)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Design Decisions & Known Limitations](#design-decisions--known-limitations)
- [License](#license)

---

## Executive BI Dashboard

The Gold analytical layer connects directly to Power BI to deliver interactive executive metrics and sales performance insights.

![Executive Dashboard](dashboard/screenshots/executive_dashboard.png)

*Figure 1: Executive Overview showing Top KPI Cards, Revenue Trajectory, Channel Split, Top 10 Products, and Regional Performance Matrix.*

---

## Business Problem & Key Objectives

Fast-Moving Consumer Goods (FMCG) distribution networks handle high-volume, multi-source daily transactions across fragmented retail and e-commerce platforms. A subsidiary's raw data rarely arrives clean, and its dimensional model rarely matches the parent enterprise's schema out of the box.

**Key Engineering & Analytical Goals:**

- **Resilient Batch Ingestion:** Ingest multi-format CSV order batches from AWS S3 landing zones without schema locks or ingestion failures.
- **Automated Data Quality & Normalization:** Clean corrupted IDs, fix city/name typos, normalize multi-variant date strings, sanitize invalid prices, and deduplicate records before warehouse staging.
- **Dimensional Conformance:** Map subsidiary-specific dimensions (customers, products, pricing) onto the parent enterprise's shared keys (`customer_code`, `product_code`) so subsidiary data can merge cleanly into group-level reporting.
- **Monthly Granularity Reconciliation:** Handle daily micro-batches from the subsidiary while reconciling full month-to-date sales quantities in the parent enterprise fact table, without double-counting or undercounting.
- **Executive Visibility:** Provide C-suite stakeholders with instant visibility into Gross Sales, Volume, Channel Splits, and Customer/Market rankings via Power BI.

---

## Lakehouse Architecture & Data Flow

```text
              ┌─────────────────────────────────┐
              │     AWS S3 Landing Storage        │
              │ (customers/, products/,           │
              │  gross_price/, orders/landing/)   │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │          BRONZE LAYER            │
              │   - Raw Delta Table Append/       │
              │     Overwrite                     │
              │   - _metadata file_name/file_size │
              │   - read_timestamp / load_date     │
              │   - Change Data Feed Enabled       │
              │   - orders: Auto-Archival to        │
              │     processed/ via dbutils.fs.mv   │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │          SILVER LAYER            │
              │   - Dedup, typo & whitespace fix   │
              │   - Regex ID cleansing (→ 999999)  │
              │   - Multi-format date parsing      │
              │   - Price sanitization (neg → abs, │
              │     invalid → 0)                    │
              │   - SHA-256 product_code generation│
              │   - Join orders/price → product_code│
              │   - Idempotent Delta MERGE UPSERT   │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │           GOLD LAYER             │
              │   sb_dim_customers / sb_dim_products│
              │   sb_dim_gross_price / sb_fact_orders│
              │            │                       │
              │            ▼                       │
              │   MERGE into parent enterprise:    │
              │   dim_customers, dim_products,     │
              │   dim_gross_price (latest per year),│
              │   fact_orders (month-grain,         │
              │   impacted-months recalculation)    │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │     POWER BI REPORTING LAYER     │
              │   - Reads vw_fact_orders_enriched │
              │     (denormalized SQL view)       │
              │   - Direct Databricks Compute     │
              │   - DAX Measures & Slicers        │
              │   - Multi-Level Drill-Downs       │
              └─────────────────────────────────┘
```

---

## Data Model

The Gold layer conforms to a **star schema**. The subsidiary ("sb_") tables are built independently each run, then merged into shared parent tables that Power BI queries through a single denormalized view.

| Table | Grain | Key | Populated By |
|---|---|---|---|
| `fmcg.gold.dim_customers` | 1 row per customer | `customer_code` | `1_customer_data_processing.py` |
| `fmcg.gold.dim_products` | 1 row per product | `product_code` (SHA-256 of product name) | `2_products_data_processing.py` |
| `fmcg.gold.dim_gross_price` | 1 row per product per year | `product_code`, `year` | `3_pricing_data_processing.py` |
| `fmcg.gold.dim_date` | 1 row per month | `date_key` (yyyyMM) | `dim_date_table_creation.py` |
| `fmcg.gold.fact_orders` | 1 row per product × customer × month | `date`, `product_code`, `customer_code` | `1_full_load_fact.py` / `2_incremental_load_fact.py` |
| `fmcg.gold.vw_fact_orders_enriched` | Denormalized reporting view | — | `sql/denormalise_table_query_fmcg.txt` |

---

## Pipeline Walkthrough

### 1. Customer Dimension — `1_customer_data_processing.py`

- **Bronze:** Reads `s3://sportschid/customers/*.csv`, tags each row with `read_timestamp` and file lineage (`_metadata.file_name`, `_metadata.file_size`), overwrites `fmcg.bronze.customers` with CDF enabled.
- **Silver:**
  - Drops duplicate `customer_id` rows.
  - Trims whitespace from `customer_name`.
  - Fixes city typos via an explicit mapping (`Bengaluruu`/`Bangalore` → `Bengaluru`, `Hyderabadd`/`Hyderbad` → `Hyderabad`, `NewDelhi`/`NewDheli`/`NewDelhee` → `New Delhi`) and nulls out any city outside the allowed set.
  - Applies title-case fix to `customer_name`.
  - Backfills a handful of known-null cities using a manually curated `customer_id → city` lookup table.
  - Casts `customer_id` to string (to match the parent's schema) and builds a composite `customer` label as `"CustomerName-City"` (or `"CustomerName-Unknown"`).
  - Adds static conformance attributes: `market = "India"`, `platform = "Sports Bar"`, `channel = "Acquisition"`.
- **Gold:** Writes `fmcg.gold.sb_dim_customers`, then merges (`customer_id → customer_code`) into the parent `fmcg.gold.dim_customers` via `whenMatchedUpdateAll().whenNotMatchedInsertAll()`.

### 2. Product Dimension — `2_products_data_processing.py`

- **Bronze:** Reads `s3://sportschid/products/*.csv` into `fmcg.bronze.products`.
- **Silver:**
  - Drops duplicate `product_id` rows.
  - Title-cases `category` and fixes the `"Protien"` → `"Protein"` spelling mistake in both `product_name` and `category`.
  - Derives a `division` from `category` (e.g., Energy/Protein Bars → `"Nutrition Bars"`, Granola & Cereals → `"Breakfast Foods"`, Electrolyte Mix → `"Hydration & Electrolytes"`, unmapped categories → `"Other"`).
  - Extracts a `variant` from any parenthetical text in the product name, e.g. `"Energy Bar (Chocolate)"` → `Chocolate`.
  - Generates a deterministic `product_code` via `SHA-256(product_name)` — this becomes the durable join key for orders and pricing.
  - Sanitizes `product_id`, defaulting non-numeric IDs to `999999`.
- **Gold:** Writes `fmcg.gold.sb_dim_products`, then merges into the parent `fmcg.gold.dim_products` on `product_code`, updating `division`, `category`, `product`, and `variant`.

### 3. Pricing Dimension — `3_pricing_data_processing.py`

- **Bronze:** Reads `s3://sportschid/gross_price/*.csv` into `fmcg.bronze.gross_price`.
- **Silver:**
  - Parses `month` across four date formats (`yyyy/MM/dd`, `dd/MM/yyyy`, `yyyy-MM-dd`, `dd-MM-yyyy`).
  - Validates `gross_price`: any value not matching a numeric pattern is set to `0`; negative numeric values are converted to positive.
  - Joins to `fmcg.silver.products` to attach `product_code`.
- **Gold:**
  - Writes `fmcg.gold.sb_dim_gross_price` at monthly grain.
  - Reduces to **one price per product per year**, using a window function that ranks rows by `is_zero` (non-zero prices preferred) then by most recent `month` — so the latest known non-zero price wins.
  - Merges the result into the parent `fmcg.gold.dim_gross_price`, keyed on `product_code` (+ `year`).

### 4. Date Dimension — `dim_date_table_creation.py`

- Generates one row per calendar month between a configurable `start_date` and `end_date` using `sequence(..., interval 1 month)`.
- Adds `date_key` (yyyyMM surrogate key), `year`, `month_name`, `month_short_name`, `quarter`, and `year_quarter`.
- Writes to `fmcg.gold.dim_date`. This is a static/reference table, rebuilt on demand rather than incrementally loaded.

### 5. Orders Fact — Full Load — `1_full_load_fact.py`

- **Bronze:** Reads all files under `s3://sportschid/orders/landing/`, appends to `fmcg.bronze.orders`, then archives the source files into `s3://sportschid/orders/processed/`.
- **Silver transformations:**
  - Drops rows with a null `order_qty`.
  - Cleans `customer_id`: keeps numeric-only values, defaults anything else to `"999999"`.
  - Strips a leading weekday token (e.g. `"Tuesday, "`) from `order_placement_date`, then parses it across five formats (`yyyy/MM/dd`, `dd-MM-yyyy`, `dd/MM/yyyy`, `MMMM dd, yyyy`, `MMMM d, yyyy`) using `F.coalesce(F.try_to_date(...))`.
  - Deduplicates on `(order_id, product_id, order_placement_date, customer_id, order_qty)`.
  - Joins to `fmcg.silver.products` to attach `product_code`.
  - Upserts into `fmcg.silver.orders` on `(order_placement_date, order_id, product_code, customer_id)`.
- **Gold:** Builds `fmcg.gold.sb_fact_orders` (renaming to `date`, `customer_code`, `sold_quantity`).
- **Parent reconciliation:** Truncates `date` to month start, aggregates `sold_quantity` by `(month_start, product_code, customer_code)`, and merges into `fmcg.gold.fact_orders` on `(date, product_code, customer_code)`.

### 6. Orders Fact — Incremental Load — `2_incremental_load_fact.py`

This is the day-to-day production path; the full-load notebook is for initial/backfill runs.

- **Bronze:** Reads only new files from `s3://sportschid/orders/landing/*.csv`, appends to `fmcg.bronze.orders`, **and** writes the same batch to a `staging_orders` table (`fmcg.bronze.staging_orders`) so downstream steps only touch the newly arrived rows. Source files are then moved to `processed/`.
- **Silver:** Applies the same cleaning rules as the full load (null filtering, customer ID sanitization, weekday-strip + multi-format date parsing, dedup, product join) — reading from the bronze staging table instead of the full bronze table — then upserts into `fmcg.silver.orders` and writes a matching `fmcg.silver.staging_orders`.
- **Gold:** Upserts the incremental batch into `fmcg.gold.sb_fact_orders`.
- **Parent reconciliation — the core reconciliation problem this project solves:**
  1. From the incremental staging batch, extract the **distinct set of calendar months touched** by the new rows (`incremental_months`).
  2. Pull **every historical row** from `fmcg.gold.sb_fact_orders` belonging to those impacted months (not just the new rows) — because a mid-month arrival means the month's running total has changed and must be fully recomputed, not incremented.
  3. Re-aggregate `sold_quantity` by `(month_start, product_code, customer_code)` for just those months.
  4. Merge (`whenMatchedUpdateAll().whenNotMatchedInsertAll()`) the recalculated monthly totals into the parent `fmcg.gold.fact_orders` — this replaces stale month-to-date figures rather than double-adding to them.
- **Cleanup:** Drops the `staging_orders` tables in bronze and silver at the end of the run so each incremental run starts clean.

### 7. Denormalized Reporting View — SQL

`sql/denormalise_table_query_fmcg.txt` creates `fmcg.gold.vw_fact_orders_enriched`, joining `fact_orders` against `dim_date` (on month start), `dim_customers`, `dim_products`, and `dim_gross_price` (on `product_code` + year), and computing `total_amount_inr = sold_quantity * price_inr`. This view is the single source Power BI queries — all denormalization/joins happen once in SQL rather than being repeated in DAX.

---

## Databricks Workflow Orchestration

The pipeline is automated using a Databricks Workflow DAG to ensure dimensional models finish processing before the downstream fact table executes:

```text
[dim_processing_customers] ──┐
[dim_processing_products]  ──┼──► [fact_processing_orders]
[dim_processing_prices]    ──┘
```

![Workflow DAG Run](dashboard/screenshots/workflow_dag_run.png)

*Figure 3: Databricks multi-task workflow DAG run.*

---

## Power BI Interactive Analytics

![Dashboard Filtered State](dashboard/screenshots/dashboard_filtered_state.png)

*Figure 4: Power BI interactive cross-filtering with Year and Market slicers.*

**Core KPI & Metric Architecture (sourced from `vw_fact_orders_enriched`):**

- **Total Gross Sales:** `SUM(total_amount_inr)`.
- **Total Sold Quantity:** `SUM(sold_quantity)`.
- **Active Customer Count:** Distinct `customer_code` within the selected time window.
- **Revenue Per Customer & Average Selling Price:** Normalized sales efficiency metrics derived from gross sales and quantity.
- **Platform Breakdown:** Share of sales across `platform` (e.g. Sports Bar vs. other subsidiaries feeding the same parent model).
- **Market & Customer Hierarchy:** Drill-down matrix from `market` → `customer` using the conformed dimension attributes.

---

## Repository Structure

```text
fmcg-lakehouse-powerbi-pipeline/
│
├── dashboard/
│   ├── Databricks_fmcg_sales_insights.pbix
│   └── screenshots/
│       ├── executive_dashboard.png
│       ├── dashboard_filtered_state.png
│       ├── workflow_dag_run.png
│       └── delta_merge_output.png
│
├── notebooks/
│   ├── 1_setup/
│   │   └── utilities.py                     # shared schema/catalog vars (bronze_schema, silver_schema, gold_schema)
│   ├── 2_dimension_data_processing/
│   │   ├── 1_customer_data_processing.py
│   │   ├── 2_products_data_processing.py
│   │   └── 3_pricing_data_processing.py
│   ├── 3_fact_data_processing/
│   │   ├── 1_full_load_fact.py
│   │   ├── 2_incremental_load_fact.py
│   │   └── dim_date_table_creation.py
│
├── sql/
│   └── denormalise_table_query_fmcg.txt      # creates vw_fact_orders_enriched
│
├── .gitignore
└── README.md
```

---

## Tech Stack

| Category | Tools |
|---|---|
| Data Lakehouse | Databricks, Apache Spark / PySpark, Delta Lake (Change Data Feed, Time Travel, `MERGE`) |
| Cloud Storage | AWS S3 |
| Data Modeling & Orchestration | Star Schema, Databricks Workflows / Jobs, notebook widgets for parameterization |
| Analytics & BI | Power BI Desktop / Service, DAX, Databricks SQL, window functions |
| Version Control | Git, GitHub |

---

## Getting Started

1. **Clone the repository**
   ```bash
   git clone https://github.com/<your-username>/fmcg-lakehouse-powerbi-pipeline.git
   cd fmcg-lakehouse-powerbi-pipeline
   ```
2. **Configure AWS S3 access** — grant your Databricks workspace read access to `s3://sportschid/{customers,products,gross_price,orders/landing}/` and write access to `s3://sportschid/orders/processed/`.
3. **Import notebooks into Databricks**, preserving the `notebooks/` folder structure so the `%run .../1_setup/utilities` references resolve correctly.
4. **Create catalog/schema** — the pipeline expects a Unity Catalog catalog named `fmcg` with `bronze`, `silver`, and `gold` schemas (defined via `utilities.py` / notebook widgets).
5. **Run order:**
   - Dimensions first: `1_customer_data_processing.py`, `2_products_data_processing.py`, `3_pricing_data_processing.py`, `dim_date_table_creation.py`.
   - Then facts: `1_full_load_fact.py` for the initial backfill, `2_incremental_load_fact.py` for subsequent daily runs.
   - Or configure the Databricks Workflow DAG described above to sequence this automatically.
6. **Create the reporting view** — run `sql/denormalise_table_query_fmcg.txt` in Databricks SQL to create `fmcg.gold.vw_fact_orders_enriched`.
7. **Open the dashboard** — launch `dashboard/Databricks_fmcg_sales_insights.pbix` in Power BI Desktop and point the Databricks connector at `vw_fact_orders_enriched`.

---

## Design Decisions & Known Limitations

Documented transparently rather than glossed over:

- **Full-load table drop:** `1_full_load_fact.py` drops and recreates `sb_fact_orders` before writing, meaning it is intended purely as a backfill/reset path, not a repeatable incremental run — that's what `2_incremental_load_fact.py` is for.
- **Manual city-fix lookup:** A small hardcoded `customer_id → city` mapping patches known null cities in the current dataset. It is not a general-purpose rule and would need to be extended (or replaced with a fuzzy-match/reference-data join) as new customers arrive.
- **Product key stability depends on typo coverage:** `product_code` is a SHA-256 hash of `product_name`, computed *after* known misspellings (e.g. "Protien") are corrected. An uncaught new misspelling in a future batch would mint a new `product_code` instead of merging into the existing product — this is a candidate for a fuzzy-matching data-quality gate.
- **Shared cleaning logic is duplicated** between `1_full_load_fact.py` and `2_incremental_load_fact.py` (customer ID regex, date parsing, dedup). A planned refactor is to centralize this in `utilities.py` as a shared `clean_orders_df()` function.
- **`vw_fact_orders_enriched` assumes month-truncated dates:** the join to `dim_date` matches on exact date equality (`fo.date = dd.month_start_date`), which only works because `fact_orders.date` is always truncated to month start upstream. Any write path that skips that truncation would silently produce unmatched rows via the `LEFT JOIN`.
- **Intermediate `.show()` / `.count()` calls are left in the notebooks intentionally** as before/after evidence of each cleaning step, at the cost of extra Spark jobs per run — a production version would strip these for performance.

---

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.
