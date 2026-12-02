"""Bronze layer: incremental, idempotent landing of raw sources.

- JSON / CSV are read with ``read_files`` + ``rescuedDataColumn``: values that
  violate the pinned ``schemaHints`` types land in ``_rescued_data`` (NULL in
  the column, original value preserved in the rescue payload) instead of
  being dropped or retyping the whole column. Excel has no native rescue -
  its dirty values surface as NULLs and are quarantined downstream by rules.
- Column names are sanitised (Delta rejects names with spaces etc.).
- ``_order_date`` (parsed from the dd/M/yyyy ``order_date`` string) partitions
  ``raw_orders`` so backfills can target a date range.
- Every write is an idempotent MERGE upsert on ``_merge_key`` (the business
  key, falling back to a content hash for rescued rows whose key could not
  be parsed), with explicit ALTER TABLE ADD COLUMN schema evolution for new
  source columns: re-running on the same files updates the same rows in
  place - never a full-table overwrite, never duplicates.
"""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import (
    BRONZE_KEYS,
    BRONZE_PARTITION_COLUMNS,
    BRONZE_TABLES,
    MERGE_KEY_COLUMN,
    ORDER_DATE_FORMAT,
    RESCUED_DATA_COLUMN,
    SOURCE_FILES,
)
from commerce_pipeline.merges import add_merge_key, ensure_table, merge_upsert


def sanitize_column_name(name: str) -> str:
    """'Customer ID' -> 'customer_id', 'Sub-Category' -> 'sub_category'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()


def sanitize_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[sanitize_column_name(c) for c in df.columns])


def add_ingestion_metadata(df: DataFrame, source_name: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.lit(SOURCE_FILES[source_name]["path"]))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def read_excel(spark: SparkSession, path: str, options: dict) -> DataFrame:
    """Read an Excel file, preferring the native reader with a read_files fallback."""
    try:
        reader = spark.read.format("excel")
        for key, value in options.items():
            reader = reader.option(key, value)
        return reader.load(path)
    except Exception:
        opts = ", ".join(f"{k} => '{v}'" for k, v in options.items())
        return spark.sql(
            f"SELECT * FROM read_files('{path}', format => 'excel', {opts}, "
            "schemaEvolutionMode => 'none')"
        )

def read_source(spark: SparkSession, source_name: str) -> DataFrame:
    cfg = SOURCE_FILES[source_name]
    fmt = cfg["format"]
    if fmt == "excel":
        df = read_excel(spark, cfg["path"], cfg["options"])
        # No native rescued-data column for Excel: normalise to NULL so every
        # bronze table has the same shape (DQ rules catch the bad values).
        df = df.withColumn(RESCUED_DATA_COLUMN, F.lit(None).cast("string"))
    else:
        options = ", ".join(f"{k} => '{v}'" for k, v in cfg["options"].items())
        hints = cfg.get("schema_hints")
        hint_sql = f", schemaHints => '{hints}'" if hints else ""
        options_sql = f", {options}" if options else ""
        df = spark.sql(
            f"SELECT * FROM read_files('{cfg['path']}', format => '{fmt}'"
            f"{hint_sql}{options_sql}, "
            f"rescuedDataColumn => '{RESCUED_DATA_COLUMN}')"
        )

    if "_metadata" in df.columns:  # read_files bookkeeping, not source data
        df = df.drop("_metadata")
    if len(df.columns) == 0:
        raise ValueError(f"Source '{source_name}' at {cfg['path']} read as empty schema")

    df = sanitize_column_names(df)
    # Sanitisation strips the leading underscore of read_files' rescue column
    # (_rescued_data -> rescued_data); restore the reserved name so every
    # bronze table carries it as _rescued_data.
    if RESCUED_DATA_COLUMN not in df.columns and "rescued_data" in df.columns:
        df = df.withColumnRenamed("rescued_data", RESCUED_DATA_COLUMN)
    df = add_ingestion_metadata(df, source_name)

    if source_name == "orders":
        # Partition column: parsed (not cast) so unparseable dates land as NULL
        # and are caught by the silver rules instead of failing ingestion.
        df = df.withColumn(
            BRONZE_PARTITION_COLUMNS["orders"],
            F.expr(
                f"try_cast(try_to_date(order_date, '{ORDER_DATE_FORMAT}') AS DATE)"
            ),
        )

    # Stable merge key: business key when present, else a content hash over
    # the row (rescued rows whose key could not be parsed still merge
    # idempotently instead of duplicating on every re-ingest).
    return add_merge_key(df, BRONZE_KEYS[source_name])

def run_bronze(spark: SparkSession) -> dict:
    """Incrementally land every source with idempotent MERGE upserts.

    Re-running on the same files is a no-op row-wise (matched keys update in
    place); new files / new rows insert; new columns are added via ALTER
    TABLE (schema evolution). Returns per-source stats and landed tables.
    """
    bronze = {}
    for source_name, table in BRONZE_TABLES.items():
        df = read_source(spark, source_name)
        # One bronze row per merge key: source duplicates (the same
        # product_id listed once per state, say) would otherwise make the
        # MERGE ambiguous; the business key defines the row identity here.
        df = df.dropDuplicates([MERGE_KEY_COLUMN])
        status = ensure_table(
            spark, table, df,
            partition_by=BRONZE_PARTITION_COLUMNS.get(source_name),
            required_cols=[RESCUED_DATA_COLUMN, "_merge_key"],
        )
        merge = merge_upsert(spark, table, df)

        landed = spark.table(table)
        bronze[source_name] = {
            "table": landed,
            "rows": landed.count(),
            "rescued_rows": landed.where(F.col(RESCUED_DATA_COLUMN).isNotNull()).count(),
            "table_status": status,
            "columns_added": merge["columns_added"],
        }
    return bronze
