# Commerce Sales Medallion Pipeline

PySpark medallion pipeline that ingests the commerce sales files from
`pei_volume` (Customer.xlsx, Orders.json, Products.csv) and serves profit
reporting views, with schema enforcement, data-quality checks, quarantine,
pytest coverage, run monitoring and email alerting.

## Architecture

```
/Volumes/pei/pei_staging/pei_volume          (source files)
        │
        ▼  bronze.py   — land raw data, sanitise column names
pei.bronze.raw_{orders,products,customers}
        │
        ▼  silver.py   — schema enforcement, cleansing, enrichment, rules
pei.silver.dim_customers / dim_products / fact_orders
pei.silver.quarantine_{customers,products,orders}   (bad rows, tagged)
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
  bronze.py    — raw ingestion from the volume
  silver.py    — schema enforcement, cleansing, enrichment, constraints
  gold.py      — profit aggregate + 4 SQL reporting views
  quality.py   — enforce_schema + declarative rule engine (quarantine)
  alerts.py    — run metrics -> pipeline_runs table
tests/
  conftest.py       — spark fixture (Databricks session or local Spark)
  test_bronze.py    — ingestion / column sanitising
  test_silver.py    — cleansing, enrichment, constraints, quarantine
  test_gold.py      — aggregation semantics
  test_quality.py   — schema + rule engine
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

* Silver enforces explicit StructTypes (`try_cast`, bad values become NULL).
* Declarative rules: not-null keys, ranges (discount ∈ [0,1], quantity > 0,
  price ≥ 0), referential checks (customer/product matched).
* Violating rows are quarantined with a `_quality_violations` tag array —
  never silently dropped.
* Every run appends per-dataset valid/quarantined counts to
  `pei.monitoring.pipeline_runs`.

## Git

The folder is git-ready (`.gitignore` excludes bytecode / outputs). To share:
push it to your Git remote, then anyone can clone via Databricks Repos
(Add data → Git) and run the notebooks / pytest suite as above.
