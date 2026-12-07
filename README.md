# Retail Mart: Databricks Lakehouse

An end-to-end retail analytics platform on Databricks. It ingests data from Salesforce, PostgreSQL and cloud file storage, builds Bronze, Silver and Gold layers with Lakeflow Spark Declarative Pipelines, adds a semantic layer with Metric Views, and serves business users through a dashboard and Genie.

This project follows the tutorial by **Narendra Kumar**. The use case and sample data come from it. My own setup, debugging and changes are listed under [My contributions](#my-contributions).

## About

Sources are real systems (Neon Postgres, a Salesforce trial org and a Unity Catalog volume), not static files. Ingestion uses Lakeflow Connect for databases and SaaS, and Auto Loader for files. Transformations are declarative, so incremental processing and data quality checks are handled by the pipeline itself.

## Project explanation

**The problem.** Retail CRM, inventory and transaction data sat in separate systems and formats. Pipelines were slow and hard to scale, and business users had no combined view of sales and service KPIs.

**What I built**

1. **Source setup.** Neon Postgres (`product_catalog`, `inventory`), Salesforce (`Account`, `Opportunity`) and a managed volume holding transaction CSVs. The sources include deliberately bad rows to test data quality rules.
2. **Ingestion (Bronze).** Lakeflow Connect pipelines for Postgres and Salesforce, configured in the UI with no code. Auto Loader for the CSV files.
3. **History tracking.** SCD Type 2 on `account` and `product_catalog`, SCD Type 1 on `opportunity` and `inventory`, to compare both behaviours.
4. **Incremental loading.** Cursor columns for Postgres, the system modstamp for Salesforce, and checkpoints for Auto Loader.
5. **Transformation (Silver).** One declarative pipeline file per table: renaming, type casting, column pruning, derived columns and data quality expectations.
6. **Gold.** A star schema with `fact_sales`, `dim_customer`, `dim_product` and `dim_calendar`, plus an `inventory` view.
7. **Semantic layer.** A Metric View with 6 measures and 15 dimensions, including synonyms and formats for Genie.
8. **Consumption.** An AI/BI dashboard, a Genie space on the Gold layer, and Genie for business users.
9. **Orchestration.** A Databricks Job runs ingestion, the Silver and Gold pipeline, and a dashboard refresh.
10. **Governance.** All objects live in Unity Catalog.
11. **AI-assisted development.** Genie Code drafted much of the code, and I reviewed and corrected it.

**Design decisions**

- **Why Lakeflow Connect and Auto Loader?** Connect handles databases and Salesforce with no code. Files have no standard watermark, so Auto Loader tracks them with checkpoints.
- **Why SCD2 on only some tables?** Account and product changes (phone, price) need history. Inventory and opportunity only need the current snapshot.
- **`expect` vs `expect_or_drop`?** Critical keys (IDs, product name) drop bad rows. Softer checks (price, category, stage) only warn, so data still flows and the counts are visible.
- **Why `is_active` in Silver?** SCD2 tables hold old versions. The flag, derived from the end date, lets Gold keep only current records.
- **Why are most dimensions views?** Silver is already clean and standardised, so copying it to Gold adds nothing. Views avoid duplicated data.
- **Why a left join in `fact_sales`?** The grain is the transaction, so no transaction is lost. Salesforce and the CSV share no ID, so the join uses the opportunity name.
- **Why a Metric View?** Measures and dimensions are defined once, so the dashboard and Genie can group by any dimension without a separate view per cut.
- **Why sequential ingestion in the Job?** Free Edition allows one ingestion pipeline at a time. In production these would run in parallel.

**Problems solved**

- Genie Code's Auto Loader cell ran continuously. Fixed by asking for a one-batch run with `availableNow` and waiting for termination.
- `fact_sales` was missing `customer_id`. Fixed by adding `account_id` from the opportunity table, which unlocked the customer join in the Metric View.
- A permission error in the first pipeline on Free Edition. Fixed by creating a new pipeline with the same code.
- A pipeline file was skipped on run. Fixed by including it as pipeline source code.
- The generated dashboard had empty widgets. Fixed with a follow-up prompt asking Genie Code to set the fields.
- Genie Code used wrong column names. Fixed by asking it to validate against the table schema.

## Architecture

```mermaid
flowchart LR
    SF[Salesforce] --> LC[Lakeflow Connect]
    PG[Postgres] --> LC
    CSV[CSV in volume] --> AL[Auto Loader]
    LC --> B[(Bronze)]
    AL --> B
    B --> S[(Silver)]
    S --> G[(Gold star schema)]
    G --> M[Metric View]
    M --> D[Dashboard]
    G --> GE[Genie space]
    J[Databricks Job] -.orchestrates.-> B
    J -.-> S
    J -.-> D
```

| Layer | Contents | Schemas |
|---|---|---|
| Bronze | Raw tables as ingested | `postgres_bronze`, `salesforce_bronze`, `blob_bronze` |
| Silver | Cleaned, standardised, quality-checked | `retail_silver` |
| Gold | Star schema and inventory view | `retail_gold` |
| Semantic | Metric View | `retail_semantic` |

## Data sources

| Source | Table | Method | History |
|---|---|---|---|
| Postgres | `product_catalog` | Lakeflow Connect | SCD2 |
| Postgres | `inventory` | Lakeflow Connect | SCD1 |
| Salesforce | `Account` | Lakeflow Connect | SCD2 |
| Salesforce | `Opportunity` | Lakeflow Connect | SCD1 |
| Volume | transactions CSV | Auto Loader | Incremental files |

## Tech stack

Databricks, Unity Catalog, Lakeflow Connect, Auto Loader, Lakeflow Spark Declarative Pipelines, PySpark, Delta Lake, Metric Views, AI/BI Dashboards, Genie, Databricks Jobs, Genie Code, Neon Postgres, Salesforce, GitHub.

## Features

- Code-free ingestion from Postgres and Salesforce
- SCD Type 1 and Type 2 side by side
- Incremental file loading with schema tracking and a rescued data column
- Inline data quality rules with drop and warn behaviour
- Derived business columns: `product_segment`, `deal_size`, `inventory_status`, `gross_amount`
- Star schema with a generated calendar dimension
- Governed Metric View reused by the dashboard and Genie
- Scheduled end-to-end Job with retries and failure notifications

## Files

| File | Purpose |
|---|---|
| `ingestion/blob_to_bronze` | Auto Loader notebook for transaction CSVs |
| `transformations/bronze_to_silver/product_catalog` | Cleans products, derives `product_segment` |
| `transformations/bronze_to_silver/inventory` | Adds `inventory_status` |
| `transformations/bronze_to_silver/account` | Renames columns, derives `is_active` |
| `transformations/bronze_to_silver/opportunity` | Stage and amount checks, derives `deal_size` |
| `transformations/bronze_to_silver/transactions` | Casts types, derives `gross_amount` |
| `transformations/silver_to_gold/fact_sales` | Joins transactions with opportunities |
| `gold_views/create_gold_views` | `dim_customer`, `dim_product`, `inventory` views |
| `gold_views/dim_calendar` | Date dimension from a start and end date |
| `semantic_layer/retail_metrics` | Metric View definition |
| `consumption/retail_dashboard.lvdash.json` | Exported dashboard |
| `orchestration/retail_end_to_end_job` | Job definition |

## Repository structure

```
Retail_mart-project/
├── README.md
├── architecture/
├── source_setup/
│   ├── neon_postgres/
│   └── data/
├── ingestion/
│   └── blob_to_bronze
├── transformations/
│   ├── bronze_to_silver/
│   │   ├── product_catalog
│   │   ├── inventory
│   │   ├── account
│   │   ├── opportunity
│   │   └── transactions
│   └── silver_to_gold/
│       └── fact_sales
├── gold_views/
├── semantic_layer/
├── consumption/
├── orchestration/
└── screenshots/
```

