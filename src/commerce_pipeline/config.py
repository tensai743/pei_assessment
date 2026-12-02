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
# The volume directory is the Auto Loader source: each bronze stream reads
# the SAME directory but only the files matching its glob, so new files
# dropped into the volume are picked up incrementally per source.
VOLUME_PATH = "/Volumes/pei/pei_staging/pei_volume"

# Checkpoints / inferred schemas live in a dedicated volume OUTSIDE the
# source directory (never matched by the glob filters). Auto Loader uses
# the checkpoint to guarantee exactly-once file processing.
CHECKPOINT_VOLUME = "/Volumes/pei/pei_staging/bronze_checkpoints"
CHECKPOINT_DIRS = {s: f"{CHECKPOINT_VOLUME}/{s}" for s in ("orders", "products", "customers")}
SCHEMA_LOCATION_DIRS = {s: f"{CHECKPOINT_VOLUME}/schema_{s}" for s in ("orders", "products", "customers")}

SOURCE_FILES = {
    "orders": {
        "path": VOLUME_PATH,
        "glob": "*.json",
        "format": "json",
        "options": {"multiLine": "true"},
        # Pin key/numeric types so a dirty value is captured by the rescued
        # data column (NULL + rescue payload) instead of retyping the whole
        # column to string.
        "schema_hints": "`Row ID` INT, `Price` DOUBLE, `Quantity` INT, `Discount` DOUBLE, `Profit` DOUBLE",
    },
    "products": {
        "path": VOLUME_PATH,
        "glob": "*.csv",
        "format": "csv",
        "options": {"header": "true"},
        "schema_hints": "`Price per product` DOUBLE",
    },
    "customers": {
        "path": VOLUME_PATH,
        "glob": "*.xlsx",
        "format": "excel",
        "options": {"headerRows": "1", "cloudFiles.schemaEvolutionMode": "none"},
    },
}

# --- Incremental ingestion (bronze v2) ---------------------------------------

RESCUED_DATA_COLUMN = "_rescued_data"
MERGE_KEY_COLUMN = "_merge_key"
QUARANTINE_KEY_COLUMN = "_quarantine_key"

# Business key per source: silver collapses append-only bronze history to
# the LATEST row per key before applying rules / SCD2 (rows whose key is
# unparseable fall back to a content hash - see merges.add_merge_key).
BRONZE_KEYS = {
    "orders": "row_id",
    "products": "product_id",
    "customers": "customer_id",
}

# Partitioning: raw_orders is partitioned by the parsed order date so
# backfills can target a date range; products/customers are small snapshots.
BRONZE_PARTITION_COLUMNS = {"orders": "_order_date"}

# Date format used by the order/ship date source strings (dd/M/yyyy).
ORDER_DATE_FORMAT = "d/M/yyyy"

# Silver: SCD Type 2 dimension bookkeeping columns.
SCD_COLUMNS = ["scd_valid_from", "scd_valid_to", "scd_is_current"]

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
    """Create every layer schema (and its catalog if needed) when missing,
    plus the volume that holds Auto Loader checkpoints."""
    for schema in SCHEMAS:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    _, catalog, staging_schema, _volume = VOLUME_PATH.strip("/").split("/")
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{staging_schema}.bronze_checkpoints")


# Every managed asset in one place (handy for validation / cleanup tooling).
ALL_ASSETS = [
    *BRONZE_TABLES.values(),
    *SILVER_TABLES.values(),
    *QUARANTINE_TABLES.values(),
    *GOLD_TABLES.values(),
    *GOLD_VIEWS.values(),
    MONITORING_TABLE,
]
