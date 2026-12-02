"""Idempotent Delta write utilities (schema evolution + MERGE upserts).

The pipeline never overwrites a bronze/silver table wholesale. Instead:

- ``ensure_table``       - CREATE TABLE IF NOT EXISTS (optionally
  partitioned). Self-migrating: an existing table that lacks required
  columns (e.g. the new SCD2 bookkeeping columns) or the requested
  partitioning is dropped and recreated - every layer is re-derivable
  from the source files.
- ``sync_columns``       - ALTER TABLE ADD COLUMN for source columns the
  target does not have yet: schema evolves incrementally (new columns are
  added, existing data is never overwritten).
- ``add_merge_key``      - stable per-row key: the business key when present,
  otherwise a content hash, so rows whose key could not be parsed at all
  (rescued rows) still merge idempotently instead of duplicating on every
  re-ingest.
- ``add_quarantine_key`` - content hash over a quarantined row so re-runs
  update the same quarantine record instead of appending duplicates.
- ``merge_upsert``       - MERGE ... WHEN MATCHED UPDATE SET * /
  WHEN NOT MATCHED INSERT *: re-ingesting the same files updates the same
  rows in place (idempotent), and brand-new keys are inserted.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import MERGE_KEY_COLUMN, QUARANTINE_KEY_COLUMN

# Per-run metadata never participates in content digests (it would change
# the hash of an otherwise identical row on every run).
_INGEST_METADATA_COLUMNS = ("_ingested_at", "_source_file")


def table_exists(spark: SparkSession, table: str) -> bool:
    return spark.catalog.tableExists(table)


def table_columns(spark: SparkSession, table: str) -> list:
    """Top-level column names of a table (partition columns included)."""
    columns = []
    for row in spark.sql(f"DESCRIBE TABLE {table}").collect():
        name = str(row["col_name"]).strip()
        if name and not name.startswith("#"):
            columns.append(name)
    return columns


def _digest_expr(df: DataFrame, columns: list):
    """Deterministic md5 digest over the given columns.

    NULLs map to '<null>' and every value is cast to string first, so the
    digest is stable, type-safe and works for variant columns (rescued
    data) as well.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in columns]
    return F.md5(F.concat_ws("\x1f", *parts))


def add_merge_key(df: DataFrame, key: str) -> DataFrame:
    """Add ``_merge_key``: the business key when present, else a content hash.

    Rows whose business key could not be parsed (their values sit in the
    rescued-data column) get a deterministic hash over the row content, so
    re-ingesting the same bad row matches and updates in place instead of
    inserting a duplicate on every run.
    """
    content_cols = [
        c for c in df.columns
        if c not in _INGEST_METADATA_COLUMNS and c not in (key, MERGE_KEY_COLUMN)
    ]
    digest = F.concat(F.lit("_rescued_"), _digest_expr(df, content_cols))
    return df.withColumn(MERGE_KEY_COLUMN, F.coalesce(F.col(key).cast("string"), digest))


def add_quarantine_key(df: DataFrame) -> DataFrame:
    """Add ``_quarantine_key``: content hash over the quarantine payload.

    Excludes per-run metadata and the boolean ``_check_*`` rule flags, so
    the same failing row produces the same key on every run and MERGEs into
    the same quarantine record (idempotent quarantines).
    """
    content_cols = [
        c for c in df.columns
        if not c.startswith("_check_")
        and c not in _INGEST_METADATA_COLUMNS
        and c != QUARANTINE_KEY_COLUMN
    ]
    return df.withColumn(QUARANTINE_KEY_COLUMN, _digest_expr(df, content_cols))


def _create_table(spark: SparkSession, table: str, df: DataFrame,
                  partition_by: str = None) -> None:
    writer = df.write.mode("overwrite").option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    writer.saveAsTable(table)


def ensure_table(spark: SparkSession, table: str, df: DataFrame,
                 partition_by: str = None, required_cols: list = None) -> str:
    """Create the table when missing; recreate it when out of date.

    A table is recreated (DROP + CREATE) when it lacks required columns or
    the requested partitioning - Delta cannot add a partition column or
    change an existing table's layout. All pipeline layers are re-derivable
    from the source files, so this is a safe self-migration on upgrade.

    Returns 'created' | 'recreated' | 'exists'.
    """
    if not table_exists(spark, table):
        _create_table(spark, table, df, partition_by)
        return "created"

    columns = set(table_columns(spark, table))
    missing = [c for c in (required_cols or []) if c not in columns]
    if partition_by and partition_by not in columns:
        missing.append(partition_by)
    if partition_by:
        detail = spark.sql(f"DESCRIBE DETAIL {table}").collect()[0]
        partition_cols = detail["partitionColumns"]  # camelCase in DESCRIBE DETAIL
        if not list(partition_cols):
            missing.append(partition_by)  # exists but not partitioned

    if missing:
        spark.sql(f"DROP TABLE IF EXISTS {table}")
        _create_table(spark, table, df, partition_by)
        return "recreated"
    return "exists"


def sync_columns(spark: SparkSession, table: str, source_df: DataFrame) -> list:
    """ALTER TABLE ADD COLUMN for source columns the table lacks.

    Incremental schema evolution: a new column in a source file is appended
    to its bronze/silver table with NULLs for existing rows - the existing
    data is never rewritten or dropped.
    """
    existing = set(table_columns(spark, table))
    added = []
    for field in source_df.schema.fields:
        if field.name not in existing:
            spark.sql(
                f"ALTER TABLE {table} ADD COLUMN `{field.name}` {field.dataType.simpleString()}"
            )
            added.append(field.name)
    return added


def merge_upsert(spark: SparkSession, target_table: str, source_df: DataFrame,
                 on: str = MERGE_KEY_COLUMN, predicate: str = None) -> dict:
    """Idempotent MERGE upsert into *target_table*.

    Matching keys update in place; new keys are inserted. Column drift is
    synced first via ``sync_columns`` (explicit schema evolution, because
    MERGE-with-schema-evolution options are not available on serverless).

    ``predicate`` optionally extends the ON condition (e.g. a date bound so
    backfill MERGEs prune partitions).
    """
    added = sync_columns(spark, target_table, source_df)
    # Multiple source rows sharing the merge key (e.g. the same product_id
    # listed once per state) would make the MERGE ambiguous - keep one row
    # per key so the upsert is well-defined and idempotent.
    source_df = source_df.dropDuplicates([on])
    target_cols = table_columns(spark, target_table)
    projection = [
        F.col(c) if c in source_df.columns else F.lit(None).cast("string").alias(c)
        for c in target_cols
    ]
    source_df.select(*projection).createOrReplaceTempView("_merge_upsert_src")

    condition = f"t.`{on}` = s.`{on}`"
    if predicate:
        condition = f"{condition} AND ({predicate})"
    spark.sql(
        f"MERGE INTO {target_table} AS t USING _merge_upsert_src AS s ON {condition} "
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
    )
    return {"columns_added": added}
