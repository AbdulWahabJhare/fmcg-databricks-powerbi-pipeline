# FMCG Sales Analytics Lakehouse & Executive BI Pipeline

An end-to-end data engineering and analytics solution implementing a Medallion Architecture on Databricks Delta Lake, orchestrated with automated multi-task workflows, and served via an interactive Power BI Executive Dashboard.

---

## Table of Contents

- [Executive BI Dashboard](#executive-bi-dashboard)
- [Business Problem & Key Objectives](#business-problem--key-objectives)
- [Lakehouse Architecture & Data Flow](#lakehouse-architecture--data-flow)
- [Detailed Pipeline Engineering](#detailed-pipeline-engineering)
- [Databricks Workflow Orchestration](#databricks-workflow-orchestration)
- [Power BI Interactive Analytics](#power-bi-interactive-analytics)
- [Repository Structure](#repository-structure)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)

---

## Executive BI Dashboard

The Gold analytical layer connects directly to Power BI to deliver interactive executive metrics and sales performance insights.

![Executive Dashboard](dashboard/screenshots/executive_dashboard.png)

*Figure 1: Executive Overview showing Top KPI Cards, Revenue Trajectory, Channel Split, Top 10 Products, and Regional Performance Matrix.*

---

## Business Problem & Key Objectives

Fast-Moving Consumer Goods (FMCG) distribution networks handle high-volume, multi-source daily transactions across fragmented retail and e-commerce platforms.

**Key Engineering & Analytical Goals:**

- **Resilient Batch Ingestion:** Ingest multi-format CSV order batches from AWS S3 landing zones without schema locks or ingestion failures.
- **Automated Data Quality & Normalization:** Clean corrupted IDs, sanitize multi-variant date strings, and deduplicate records before warehouse staging.
- **Monthly Granularity Reconciliation:** Handle daily micro-batches from subsidiaries while reconciling full month-to-date sales quantities in the parent enterprise fact table to prevent undercounting.
- **Executive Visibility:** Provide C-suite stakeholders with instant visibility into Gross Sales, Volume, Channel Splits, and Customer/Market rankings.

---

## Lakehouse Architecture & Data Flow

The solution is built on a **Medallion Architecture (Bronze ➔ Silver ➔ Gold)** using Delta Lake and PySpark:

```text
              ┌─────────────────────────────────┐
              │     AWS S3 Landing Storage       │
              │ (Daily Batch CSV Order Feeds)    │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │          BRONZE LAYER            │
              │   - Raw Delta Table Append       │
              │   - Metadata & Timestamp Audit   │
              │   - Enable Change Data Feed      │
              │   - Auto-Archival to Processed/  │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │          SILVER LAYER            │
              │   - Regex Identifier Cleaning    │
              │   - Multi-Format Date Parsing    │
              │   - Dimension Code Enrichment    │
              │   - Idempotent Delta Upsert      │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │           GOLD LAYER             │
              │   - Daily Fact (sb_fact_orders)  │
              │   - Impacted Months Isolation    │
              │   - Parent Monthly Recalc Merge  │
              └────────────────┬────────────────┘
                               │
                               ▼
              ┌─────────────────────────────────┐
              │     POWER BI REPORTING LAYER     │
              │   - Direct Databricks Compute    │
              │   - DAX Measures & Slicers       │
              │   - Multi-Level Drill-Downs      │
              └─────────────────────────────────┘
```

---

## Detailed Pipeline Engineering

### 1. Bronze Layer (Ingestion & Storage Governance)

- Ingests incoming batch CSV files from `s3://sportschid/orders/landing/`.
- Extracts file-level lineage using Databricks hidden metadata columns (`_metadata.file_name`, `_metadata.file_size`) and appends a `load_date` audit timestamp.
- Writes raw data to `fmcg.bronze.orders` with Delta Lake Change Data Feed (CDF) enabled.
- Automatically archives consumed files into `s3://sportschid/orders/processed/` using `dbutils.fs.mv` to maintain an idempotent landing state.

### 2. Silver Layer (Transformation, Quality & Dimension Enrichment)

- **Null Filtering:** Drops malformed records lacking `order_qty`.
- **Regex Identifier Cleansing:** Evaluates `customer_id` using regex pattern `^[0-9]+$` to isolate corrupted IDs and assign default surrogate identifiers (`999999`).
- **Multi-Format Date Normalization:** Strips text weekday prefixes (e.g., `Tuesday, `) and standardizes mixed arrival formats (`yyyy/MM/dd`, `dd-MM-yyyy`, `dd/MM/yyyy`, `MMMM dd, yyyy`) into ANSI `DateType` using `F.coalesce()` and `F.try_to_date()`.
- **Dimension Key Mapping:** Enriches transactional records by joining against `fmcg.silver.products` to map source `product_id` to standardized SHA-256 `product_code` keys.
- **Delta Lake Merge:** Executes idempotent upserts into `fmcg.silver.orders` on composite business keys (`order_id`, `order_placement_date`, `customer_id`, `product_code`).

### 3. Gold Layer (Fact Processing & Monthly Recalculation)

- Builds daily subsidiary fact tables (`fmcg.gold.sb_fact_orders`).
- **Dynamic Month Isolation:** Extracts distinct calendar months impacted by incoming micro-batches.
- **Parent Monthly Recalculation:** Pulls historical month-to-date transactions from `sb_fact_orders` for all affected months, re-aggregates total quantities by `(date, product_code, customer_code)`, and merges them into the parent enterprise table `fmcg.gold.fact_orders`.

![Delta Merge Output](dashboard/screenshots/delta_merge_output.png)

*Figure 2: Delta Lake incremental month recalculation and parent upsert execution.*

---

## Databricks Workflow Orchestration

The pipeline is automated using a Databricks Workflow DAG to ensure dimensional models finish processing before downstream fact tables execute:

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

**Core KPI & Metric Architecture:**

- **Total Gross Sales:** Aggregate monetary value of distributed stock.
- **Total Sold Quantity:** Total units processed across regional supply chains.
- **Active Customer Count:** Unique purchasing business accounts within selected time windows.
- **Revenue Per Customer & Average Selling Price:** Normalized sales efficiency metrics.
- **Platform Breakdown:** Share of sales across e-commerce platforms vs. retail distributors.
- **Market & Customer Hierarchy:** Interactive drill-down matrix from regional market down to individual retail accounts.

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
│   │   └── utilities.py
│   ├── 2_dimension_data_processing/
│   │   ├── 1_customer_data_processing.py
│   │   ├── 2_products_data_processing.py
│   │   └── 3_pricing_data_processing.py
│   └── 3_fact_data_processing/
│       ├── 1_full_load_fact.py
│       ├── 2_incremental_load_fact.py
│       └── parent_incremental_load.py
│
├── sql/
│   ├── denormalized_view_query.sql
│   └── parent_incremental_load.sql
│
├── .gitignore
└── README.md
```

---

## Tech Stack

| Category | Tools |
|---|---|
| Data Lakehouse | Databricks, Apache Spark / PySpark, Delta Lake (CDF, Time Travel, Merges) |
| Cloud Storage | AWS S3 |
| Data Modeling & Orchestration | Star Schema, Databricks Workflows / Jobs |
| Analytics & BI | Power BI Desktop / Service, DAX, Databricks SQL |
| Version Control | Git, GitHub |

---

## Getting Started

1. **Clone the repository**
   ```bash
   git clone https://github.com/<your-username>/fmcg-lakehouse-powerbi-pipeline.git
   cd fmcg-lakehouse-powerbi-pipeline
   ```
2. **Configure AWS S3 access** — set up credentials/instance profile with read access to `s3://sportschid/orders/landing/` and write access to `s3://sportschid/orders/processed/`.
3. **Import notebooks into Databricks** — upload the contents of `notebooks/` to your workspace, preserving the folder structure.
4. **Run dimension notebooks first**, then the fact notebooks, or configure the Databricks Workflow DAG described above to handle sequencing automatically.
5. **Open the dashboard** — launch `dashboard/Databricks_fmcg_sales_insights.pbix` in Power BI Desktop and point the Databricks connector at your Gold layer tables.

