# Commerce Sales Medallion Pipeline

PySpark medallion pipeline that ingests the commerce sales files from
`pei_volume` (Customer.xlsx, Orders.json, Products.csv) and serves profit
reporting views, with schema enforcement, data-quality checks, quarantine,
pytest coverage, run monitoring and email alerting.

## Architecture

```
/Volumes/pei/pei_staging/pei_volume          (source files)
        │
        ▼  bronze.py   — read_files + rescued data, idempotent MERGE upserts,
                        schema evolution (ALTER ADD), partitioned by order date
pei.bronze.raw_{orders,products,customers}
        │
        ▼  silver.py   — schema enforcement, cleansing, enrichment, rules,
                        SCD Type 2 dimensions, idempotent fact/quarantine MERGEs
pei.silver.dim_customers / dim_products / fact_orders
pei.silver.quarantine_{customers,products,orders}   (bad rows, tagged + rescue context)
        │
        ▼  gold.py     — aggregate + reporting views
pei.gold.profit_aggregate
pei.gold.v_profit_by_year / v_profit_by_year_category /
                    v_profit_by_customer / v_profit_by_customer_year
        │
        ▼  alerts.py   — run statistics for monitoring
pei.monitoring.pipeline_runs
```

Each medallion layer has its own schema: **pei.bronze → pei.silver → pei.gold**
(plus pei.monitoring for run statistics). pei_staging is used only for the
source volume.

## Project layout

```
src/commerce_pipeline/
  config.py    — all table/view names, source paths, parameterization
  bronze.py    — incremental raw ingestion (read_files, rescued data, MERGE)
  merges.py    — idempotent write utilities: ensure_table, sync_columns,
                 merge_upsert, merge/quarantine content-hash keys
  scd2.py      — SCD Type 2 dimension logic (pure diff + catalog apply)
  silver.py    — schema enforcement, cleansing, enrichment, constraints
  gold.py      — profit aggregate + 4 SQL reporting views
  quality.py   — enforce_schema + declarative rule engine (quarantine)
  alerts.py    — run metrics -> pipeline_runs table
tests/
  conftest.py          — spark fixture (Databricks session or local Spark)
  test_bronze.py       — ingestion / column sanitising
  test_silver.py       — cleansing, enrichment, constraints, quarantine
  test_gold.py         — aggregation semantics
  test_quality.py      — schema + rule engine
  test_incremental.py  — merge keys, SCD2 change detection, rescued-data
                         propagation, idempotency contracts
notebooks/
  run_pipeline.ipynb  — bronze → silver → gold → monitoring, end to end
  run_tests.ipynb     — installs pytest and runs the suite on the cluster
requirements.txt, .gitignore
```

## Configuration (modular & parameterized)

Everything is driven by `src/commerce_pipeline/config.py`. Override the
catalog or any layer schema with environment variables — no code edits:

```
export PIPELINE_CATALOG=pei              # default
export PIPELINE_BRONZE_SCHEMA=bronze     # default
export PIPELINE_SILVER_SCHEMA=silver     # default
export PIPELINE_GOLD_SCHEMA=gold         # default
export PIPELINE_MONITORING_SCHEMA=monitoring   # default
```

`config.ensure_schema(spark)` creates all layer schemas when missing, and
`config.ALL_ASSETS` lists every managed table/view for validation tooling.

## Running

* **Databricks**: open `notebooks/run_pipeline` and run all cells (creates
  the schema, rebuilds every layer, records run metrics). Run tests via
  `notebooks/run_tests`.
* **Scheduled**: the `Commerce Sales Pipeline - Daily` job runs the notebook
  every day at 06:00 UTC and emails venkatnarendra123@gmail.com on failure.
* **Local development**: `pip install -r requirements.txt` then
  `pytest tests/` (falls back to a local SparkSession).

## Data quality & monitoring

* Bronze ingests JSON/CSV with `read_files` + `rescuedDataColumn` and pinned
  `schemaHints`: values that violate the hinted types land in `_rescued_data`
  (NULL in the column, original value preserved) instead of being dropped or
  retyping the column. Excel has no native rescue; its dirty values surface as
  NULLs and are caught by silver rules.
* Every bronze/silver write is an **idempotent MERGE upsert** on the business
  key (`row_id` / `product_id` / `customer_id`, with a content-hash fallback
  for rows whose key is unparseable) — re-running on the same sources is a
  no-op row-wise; never a full-table overwrite. Source duplicates of the same
  business key (e.g. one product listed per state) collapse to one row.
* **Schema evolution**: new source columns are appended via
  `ALTER TABLE ADD COLUMN` (add-only, existing data never rewritten). Tables
  missing required columns (e.g. the SCD2 bookkeeping columns after an
  upgrade) self-migrate by recreate — every layer is re-derivable.
* `raw_orders` is partitioned by the parsed `_order_date` and
  `silver.fact_orders` by `order_date`, so backfills can target a date range
  (`silver.run_silver(spark, since='2016-01-01')`).
* **SCD Type 2 dimensions**: `dim_customers` / `dim_products` keep full
  history via `scd_valid_from` / `scd_valid_to` / `scd_is_current`; unchanged
  rows are untouched on re-runs.
* Silver enforces explicit StructTypes (`try_cast`, bad values become NULL).
* Declarative rules: not-null keys, ranges (discount ∈ [0,1], quantity > 0,
  price ≥ 0), referential checks (customer/product matched), plus
  `rescued_data_empty` (bronze rescue context propagates into the
  silver quarantine rows with the rescue payload attached) and
  `row_id_not_null` (the fact MERGE key).
* Violating rows are quarantined with a `_quality_violations` tag array —
  never silently dropped — and quarantine tables themselves MERGE
  idempotently on a content hash.
* Every run appends per-dataset valid/quarantined counts to
  `pei.monitoring.pipeline_runs`.
* The `run_pipeline` notebook ends with an idempotency proof: it re-runs
  every layer on the same sources and asserts no row count changed.

## Git

The folder is git-ready (`.gitignore` excludes bytecode / outputs). To share:
push it to your Git remote, then anyone can clone via Databricks Repos
(Add data → Git) and run the notebooks / pytest suite as above.
