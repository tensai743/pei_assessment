"""Bronze layer: append-only raw landing zone fed by Auto Loader (cloudFiles).

Bronze is the immutable source of truth for the pipeline:

- Ingestion is an Auto Loader stream (``cloudFiles``) with
  ``Trigger.AvailableNow``: every run processes only files that are new
  since the last run (the checkpoint guarantees exactly-once file
  processing) and APPENDS their rows - nothing in bronze is ever updated,
  deduplicated or overwritten. Re-running on unchanged sources lands zero
  rows; a corrected re-upload simply appends a newer copy, and silver
  collapses duplicate business keys to the latest row.
- JSON / CSV are read with pinned ``schemaHints`` + ``rescuedDataColumn``:
  values that violate the hinted types land in ``_rescued_data`` (NULL in
  the column, original value preserved in the rescue payload) instead of
  being dropped or retyping the whole column. Excel has no native rescue -
  its dirty values surface as NULLs and are caught downstream by rules.
- Column names are sanitised (Delta rejects spaces etc.); the reserved
  rescue-column name is restored after sanitisation.
- ``_source_file`` carries the true per-row source file path (Auto Loader
  file metadata), ``_ingested_at`` the processing time, and ``_order_date``
  (parsed from the dd/M/yyyy string) partitions ``raw_orders`` so backfills
  can target a date range.
- Schema evolution: new source columns are appended to the bronze tables
  via ALTER TABLE ADD COLUMN (add-only); columns that vanish from the
  source are filled with typed NULLs so appends keep succeeding.
"""

import re
import time

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import (
    BRONZE_PARTITION_COLUMNS,
    BRONZE_TABLES,
    CHECKPOINT_DIRS,
    ORDER_DATE_FORMAT,
    RESCUED_DATA_COLUMN,
    SCHEMA_LOCATION_DIRS,
    SOURCE_FILES,
)
from commerce_pipeline.merges import (
    ensure_table_from_schema,
    sync_columns,
)


def sanitize_column_name(name: str) -> str:
    """'Customer ID' -> 'customer_id', 'Sub-Category' -> 'sub_category'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()


def sanitize_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[sanitize_column_name(c) for c in df.columns])


def read_source_stream(spark: SparkSession, source_name: str) -> DataFrame:
    """cloudFiles stream for one source, shaped to the bronze column contract.

    Every source reads the same volume directory but only ingests the files
    matching its glob, so a new *.json / *.csv / *.xlsx dropped into the
    volume is picked up by exactly the right stream.
    """
    cfg = SOURCE_FILES[source_name]
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cfg["format"])
        .option("cloudFiles.schemaLocation", SCHEMA_LOCATION_DIRS[source_name])
        .option("cloudFiles.rescuedDataColumn", RESCUED_DATA_COLUMN)
        .option("pathGlobFilter", cfg["glob"])
    )
    if cfg.get("schema_hints"):
        reader = reader.option("cloudFiles.schemaHints", cfg["schema_hints"])
    for key, value in cfg["options"].items():
        reader = reader.option(key, value)
    df = reader.load(cfg["path"])

    if cfg["format"] == "excel":
        # No native rescued-data column for Excel: normalise to NULL so
        # every bronze table has the same shape (rules catch bad values).
        df = df.withColumn(RESCUED_DATA_COLUMN, F.lit(None).cast("string"))

    df = sanitize_column_names(df)
    # Sanitisation strips the leading underscore of the rescue column
    # (_rescued_data -> rescued_data); restore the reserved name so every
    # bronze table carries it as _rescued_data.
    if RESCUED_DATA_COLUMN not in df.columns and "rescued_data" in df.columns:
        df = df.withColumnRenamed("rescued_data", RESCUED_DATA_COLUMN)

    df = (
        df.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )

    if source_name == "orders":
        # Partition column: parsed (not cast) so unparseable dates land as NULL
        # and are caught by the silver rules instead of failing ingestion.
        df = df.withColumn(
            BRONZE_PARTITION_COLUMNS["orders"],
            F.expr(
                f"try_cast(try_to_date(order_date, '{ORDER_DATE_FORMAT}') AS DATE)"
            ),
        )
    return df


def _fill_columns_missing_from_stream(spark: SparkSession, table: str,
                                      stream: DataFrame) -> DataFrame:
    """Typed NULLs for table columns the source no longer provides, so the
    append keeps succeeding when a source column disappears."""
    described = {
        str(row["col_name"]).strip(): str(row["data_type"]).strip()
        for row in spark.sql(f"DESCRIBE TABLE {table}").collect()
        if not str(row["col_name"]).strip().startswith("#")
    }
    for column, data_type in described.items():
        if column not in stream.columns:
            stream = stream.withColumn(column, F.lit(None).cast(data_type))
    return stream


def _clear_checkpoint(source_name: str) -> None:
    """Delete a source's Auto Loader checkpoint + inferred schema.

    Required whenever its bronze table is (re)created: the checkpoint
    remembers already-processed files, which would otherwise never land in
    the fresh (empty) table.
    """
    paths = (CHECKPOINT_DIRS[source_name], SCHEMA_LOCATION_DIRS[source_name])
    removed = False

    # Preferred: the Databricks SDK Files API, which works from any runtime
    # (notebook cell, job task, plain python) - unlike the notebook-injected
    # dbutils global, which is invisible to imported modules.
    try:
        from databricks.sdk import WorkspaceClient
        client = WorkspaceClient()
        for path in paths:
            try:
                client.files.delete_directory(path)
            except Exception:
                pass  # directory may not exist yet
        removed = True
    except ImportError:
        pass

    # Fallback for runtimes without the SDK: classic DBUtils.
    if not removed:
        try:
            from dbruntime.dbutils import DBUtils
            dbutils = DBUtils()
            for path in paths:
                try:
                    dbutils.fs.rm(path, True)
                except Exception:
                    pass  # directory may not exist yet
            removed = True
        except ImportError:
            pass

    if not removed:
        raise RuntimeError(
            "clearing Auto Loader checkpoints requires the databricks SDK "
            "(databricks-sdk) or the dbutils runtime"
        )


def _wait_for_streams(spark: SparkSession, timeout_s: int = 900) -> None:
    """Block until no streaming queries remain active.

    AvailableNow queries finish once every available file is processed;
    the initial sleep lets a query register (or finish outright when there
    is nothing new to ingest) before the active-list polling starts.
    """
    time.sleep(5)
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        if not spark.streams.active:
            time.sleep(3)  # settle: the query list can lag termination
            if not spark.streams.active:
                return
        else:
            time.sleep(2)
    raise TimeoutError("Auto Loader queries did not finish within the timeout")


def run_bronze(spark: SparkSession) -> dict:
    """Append every NEW source file to its bronze table - exactly once.

    Auto Loader tracks processed files in the checkpoint: re-running on
    unchanged sources appends nothing (rows_landed == 0 per source); only
    new (or modified) files are ingested. Bronze rows are never updated or
    deduplicated - silver collapses duplicate business keys to the latest
    copy. Returns per-source stats and the landed tables.
    """
    results = {}
    for source_name, table in BRONZE_TABLES.items():
        stream = read_source_stream(spark, source_name)

        status = ensure_table_from_schema(
            spark, table, stream.schema,
            partition_by=BRONZE_PARTITION_COLUMNS.get(source_name),
            required_cols=[RESCUED_DATA_COLUMN, "_source_file", "_ingested_at"],
        )
        if status in ("created", "recreated"):
            # fresh (empty) table: make the checkpoint forget old files
            _clear_checkpoint(source_name)
            rows_before, columns_added = 0, []
        else:
            rows_before = spark.table(table).count()
            columns_added = sync_columns(spark, table, stream)
            stream = _fill_columns_missing_from_stream(spark, table, stream)

        writer = (
            stream.writeStream.format("delta")
            .option("checkpointLocation", CHECKPOINT_DIRS[source_name])
            .queryName(f"bronze_{source_name}")
        )
        if BRONZE_PARTITION_COLUMNS.get(source_name):
            writer = writer.partitionBy(BRONZE_PARTITION_COLUMNS[source_name])
        writer.trigger(availableNow=True).toTable(table)

        _wait_for_streams(spark)

        landed = spark.table(table)
        rows_total = landed.count()
        results[source_name] = {
            "table": landed,
            "rows": rows_total,
            "rows_landed": rows_total - rows_before if status == "exists" else rows_total,
            "rescued_rows": landed.where(F.col(RESCUED_DATA_COLUMN).isNotNull()).count(),
            "table_status": status,
            "columns_added": columns_added,
        }
    return results
