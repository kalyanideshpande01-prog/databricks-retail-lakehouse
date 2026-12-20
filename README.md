# Retail Lakehouse on Databricks

An end-to-end, incremental **data engineering pipeline** for an e-commerce business, built on
Databricks with Delta Lake, Unity Catalog, Auto Loader, Structured Streaming, and Databricks Asset Bundles.

Raw files land in a cloud drop zone → they're ingested incrementally → cleaned and modelled
(including a **Type 2 slowly changing dimension**) → aggregated into BI tables → gated by automated
**data quality checks** → shown on a dashboard. Everything is deployed as code and unit-tested in CI.

## Architecture

```mermaid
flowchart LR
    subgraph Source["Source system (simulated)"]
        G[01_generate_data<br/>CSV + nested JSON<br/>with dirty records]
    end
    subgraph UC["Unity Catalog"]
        V[(Volume<br/>retail_raw.landing)]
        subgraph B["Bronze"]
            B1[customers]:::b
            B2[products]:::b
            B3[orders]:::b
        end
        subgraph S["Silver"]
            S1[dim_customers<br/>SCD2]:::s
            S2[dim_products<br/>SCD1]:::s
            S3[orders]:::s
            S4[order_items]:::s
            Q[quarantine]:::q
        end
        subgraph Gd["Gold"]
            G1[daily_sales]:::g
            G2[sales_by_customer_city]:::g
            G3[customer_360]:::g
            G4[product_performance]:::g
        end
        DQ[retail_ops.dq_results]
    end
    G --> V -->|Auto Loader| B
    B -->|stream + foreachBatch MERGE| S
    S --> Gd
    S & Gd -->|05_data_quality gate| DQ
    Gd --> D[AI/BI Dashboard]

    classDef b fill:#cd7f32,color:#fff
    classDef s fill:#a8a9ad,color:#000
    classDef g fill:#d4af37,color:#000
    classDef q fill:#c0392b,color:#fff
```

Orchestrated as one **Databricks Job** (defined in [`resources/retail_lakehouse_job.yml`](resources/retail_lakehouse_job.yml)):

`setup → generate_raw_data → bronze_ingest → silver_transform → gold_aggregate → data_quality_gate`

A full run on serverless compute (Databricks Free Edition) takes about 3 minutes:

![Job run timeline](docs/images/job_run_timeline.png)

## What this project demonstrates

| Skill | Where |
|---|---|
| Incremental file ingestion with **Auto Loader**, schema inference & evolution (`_rescued_data`) | [`02_bronze_ingest.py`](src/02_bronze_ingest.py) |
| **Medallion architecture** (bronze / silver / gold) on **Delta Lake** + **Unity Catalog** | all of `src/` |
| Exactly-once, idempotent processing: Structured Streaming `availableNow` + `foreachBatch` + `MERGE` | [`03_silver_transform.py`](src/03_silver_transform.py) |
| **SCD Type 2** dimension (history of customer moves) and **SCD Type 1** (product prices) | [`03_silver_transform.py`](src/03_silver_transform.py), [`transforms.py`](src/lakehouse/transforms.py) |
| Flattening **nested JSON** (arrays of structs) with higher-order functions | [`transforms.py`](src/lakehouse/transforms.py) |
| Data validation with a **quarantine** table instead of silently dropping bad rows | [`transforms.py`](src/lakehouse/transforms.py) |
| **Point-in-time join** to an SCD2 dimension | [`04_gold_aggregate.py`](src/04_gold_aggregate.py) |
| Dimensional modelling: facts, dimensions, customer 360 / segmentation | [`04_gold_aggregate.py`](src/04_gold_aggregate.py) |
| **Data quality gate** that fails the job, with a results history table | [`05_data_quality.py`](src/05_data_quality.py) |
| Liquid clustering, identity columns, table comments | silver DDL |
| **Infrastructure as code** with Databricks Asset Bundles (dev/prod targets) | [`databricks.yml`](databricks.yml) |
| **Unit tests** for PySpark logic + **CI** with GitHub Actions | [`tests/`](tests/), [`.github/workflows/ci.yml`](.github/workflows/ci.yml) |

## Data model

**Source data** (generated, ~2,000 orders per run): 500 customers, 120 products across 6 categories,
nested JSON orders with 1–4 line items. About 2% of records are deliberately broken: duplicate
deliveries, missing keys, invalid emails, negative quantities, and orders for customers that don't exist.

| Layer | Table | Grain / notes |
|---|---|---|
| Bronze | `customers`, `products`, `orders` | Raw rows, plus `_source_file` and `_ingested_at` |
| Silver | `dim_customers` | One row per customer **version** (`effective_from`, `effective_to`, `is_current`) |
| Silver | `dim_products` | One row per product, latest price |
| Silver | `orders` | One row per order, with `order_amount` and `units` |
| Silver | `order_items` | One row per order line |
| Silver | `quarantine` | Rejected record as JSON + list of broken rules + source file |
| Gold | `daily_sales` | Revenue, AOV, return rate, express share per day |
| Gold | `sales_by_customer_city` | Revenue by the city the customer lived in **at order time** |
| Gold | `customer_360` | LTV, recency, frequency, segment (VIP / Loyal / At risk / …) |
| Gold | `product_performance` | Units, revenue, rank within category |
| Ops | `dq_results` | One row per check per run |

## How to run it

### Option A: in the browser (quickest, free)

1. Sign up for **[Databricks Free Edition](https://www.databricks.com/learn/free-edition)** (serverless, includes Unity Catalog).
2. Push this repo to your GitHub, then in Databricks go to **Workspace → Create → Git folder** and paste the repo URL.
3. Open the notebooks in `src/` and run them in order `00` → `05`. The default catalog is `workspace`
   (Free Edition's default). If yours is different, change the `catalog` widget at the top.
4. Run `01` → `05` a **second and third time**: you'll see only the new files get ingested, customers who moved
   get a new SCD2 version, and duplicate orders are ignored.
5. Optional: create the Job from the UI (Workflows → Create job) with the six notebooks as tasks, or use Option B.

### Option B: deploy as code with Asset Bundles

```bash
# install the CLI: https://docs.databricks.com/dev-tools/cli/install.html
databricks auth login --host https://<your-workspace>.cloud.databricks.com
# set the same host in databricks.yml, then:
databricks bundle validate
databricks bundle deploy -t dev
databricks bundle run retail_lakehouse_job -t dev
```

### Run the unit tests locally

Needs Python 3.10+ and Java 17.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt
pytest -q
```

### Build the dashboard

Databricks → **Dashboards → Create dashboard**, add each query in
[`dashboards/retail_dashboard_queries.sql`](dashboards/retail_dashboard_queries.sql) as a dataset, and add
KPI counters, a revenue line chart, city revenue bars, a segment breakdown, and a data quality table.
Take a screenshot for this README.

## Design decisions (talking points for interviews)

- **Why Auto Loader + `availableNow`?** You get streaming's exactly-once file tracking with batch pricing:
  the job starts, processes only new files, and shuts down. Moving to real-time later is just a trigger change.
- **Why MERGE in `foreachBatch` rather than append?** Sources deliver duplicates (at-least-once). An insert-only
  MERGE on `order_id` makes every run idempotent, so retries and backfills are safe.
- **Why keep transforms in a Python module?** Notebooks stay thin orchestration. The logic is plain PySpark
  that runs and gets tested on a laptop or in CI without a cluster.
- **Why quarantine instead of drop?** Dropped rows are invisible. Quarantined rows can be counted, alerted on
  (see the quarantine-rate check), fixed upstream, and replayed.
- **SCD2 edge cases handled:** unchanged rows produce no writes (hash compare), late or out-of-order updates
  are ignored, and orders before the first snapshot still resolve via the point-in-time join.
- **Known trade-off:** if one customer changes twice inside a single micro-batch, only the latest change is kept.
  Fixing this would mean ordering versions within the batch before the merge.

## Ideas to extend it

- Rewrite silver/gold as a **Lakeflow Declarative Pipeline** (DLT) using `@dlt.expect` and `APPLY CHANGES INTO` (SCD2), then compare the two approaches.
- Ingest a real public dataset or API (e.g. NYC Taxi in `/databricks-datasets`, or a weather API) as a second source.
- Add **Change Data Feed** on silver and make gold incremental instead of full rebuilds.
- Add row-level security / column masking on `email` with Unity Catalog.
- Add alerting (Databricks SQL Alerts) on `dq_results`.

## Repository layout

```
├── databricks.yml                 # Asset Bundle (dev/prod targets)
├── resources/retail_lakehouse_job.yml
├── src/
│   ├── 00_setup.py                # schemas + landing volume
│   ├── 01_generate_data.py        # source-system simulator
│   ├── 02_bronze_ingest.py        # Auto Loader
│   ├── 03_silver_transform.py     # validation, SCD1/SCD2, MERGE
│   ├── 04_gold_aggregate.py       # BI tables
│   ├── 05_data_quality.py         # DQ gate
│   └── lakehouse/transforms.py    # tested PySpark logic
├── tests/                         # pytest + local Spark
├── dashboards/retail_dashboard_queries.sql
└── .github/workflows/ci.yml
```
