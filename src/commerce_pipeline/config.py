"""Central configuration for the commerce sales medallion pipeline.

Every table name, source path and tuning knob lives here so the pipeline can
be re-pointed at a different catalog / schemas / volume without touching any
logic. Each medallion layer gets its own schema (bronze / silver / gold),
plus a monitoring schema for run statistics.

Override via environment variables or pipeline parameters without editing code:

    PIPELINE_CATALOG            (default: pei)
    PIPELINE_BRONZE_SCHEMA      (default: bronze)
    PIPELINE_SILVER_SCHEMA      (default: silver)
    PIPELINE_GOLD_SCHEMA        (default: gold)
    PIPELINE_MONITORING_SCHEMA  (default: monitoring)
"""

import os

from pyspark.sql import SparkSession


# --- Target catalog / schema (parameterized) --------------------------------
def _env(name: str, default: str) -> str:
    """Read a setting from the environment, falling back to the default."""
    return os.environ.get(name, default).strip() or default


CATALOG = _env("PIPELINE_CATALOG", "pei")
BRONZE_SCHEMA = f"{CATALOG}.{_env('PIPELINE_BRONZE_SCHEMA', 'bronze')}"
SILVER_SCHEMA = f"{CATALOG}.{_env('PIPELINE_SILVER_SCHEMA', 'silver')}"
GOLD_SCHEMA = f"{CATALOG}.{_env('PIPELINE_GOLD_SCHEMA', 'gold')}"
MONITORING_SCHEMA = f"{CATALOG}.{_env('PIPELINE_MONITORING_SCHEMA', 'monitoring')}"

SCHEMAS = [BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, MONITORING_SCHEMA]


# --- Source data ------------------------------------------------------------
VOLUME_PATH = "/Volumes/pei/pei_staging/pei_volume"

SOURCE_FILES = {
    "orders": {
        "path": f"{VOLUME_PATH}/Orders.json",
        "format": "json",
        "options": {"multiLine": "true"},
    },
    "products": {
        "path": f"{VOLUME_PATH}/Products.csv",
        "format": "csv",
        "options": {"header": "true"},
    },
    "customers": {
        "path": f"{VOLUME_PATH}/Customer.xlsx",
        "format": "excel",
        "options": {"headerRows": "1"},
    },
}

# --- Bronze (raw, as-landed) ------------------------------------------------
BRONZE_TABLES = {
    "orders": f"{BRONZE_SCHEMA}.raw_orders",
    "products": f"{BRONZE_SCHEMA}.raw_products",
    "customers": f"{BRONZE_SCHEMA}.raw_customers",
}

# --- Silver (cleansed + enriched, constrained) ------------------------------
SILVER_TABLES = {
    "customers": f"{SILVER_SCHEMA}.dim_customers",
    "products": f"{SILVER_SCHEMA}.dim_products",
    "orders": f"{SILVER_SCHEMA}.fact_orders",
}

QUARANTINE_TABLES = {
    "customers": f"{SILVER_SCHEMA}.quarantine_customers",
    "products": f"{SILVER_SCHEMA}.quarantine_products",
    "orders": f"{SILVER_SCHEMA}.quarantine_orders",
}

# --- Gold (aggregates + SQL reporting views) --------------------------------
GOLD_TABLES = {
    "profit_aggregate": f"{GOLD_SCHEMA}.profit_aggregate",
}

GOLD_VIEWS = {
    "profit_by_year": f"{GOLD_SCHEMA}.v_profit_by_year",
    "profit_by_year_category": f"{GOLD_SCHEMA}.v_profit_by_year_category",
    "profit_by_customer": f"{GOLD_SCHEMA}.v_profit_by_customer",
    "profit_by_customer_year": f"{GOLD_SCHEMA}.v_profit_by_customer_year",
}

# --- Monitoring / alerting --------------------------------------------------
MONITORING_TABLE = f"{MONITORING_SCHEMA}.pipeline_runs"

# --- Schema bootstrap -------------------------------------------------------


def ensure_schema(spark: SparkSession) -> None:
    """Create every layer schema (and its catalog if needed) when missing."""
    for schema in SCHEMAS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")


# Every managed asset in one place (handy for validation / cleanup tooling).
ALL_ASSETS = [
    *BRONZE_TABLES.values(),
    *SILVER_TABLES.values(),
    *QUARANTINE_TABLES.values(),
    *GOLD_TABLES.values(),
    *GOLD_VIEWS.values(),
    MONITORING_TABLE,
]
