"""Slowly Changing Dimension Type 2 (SCD2) logic.

Silver dimensions keep their full history: when a business row changes,
the currently-valid version is closed (``scd_valid_to`` set,
``scd_is_current`` = false) and the new version appended. Unchanged rows
produce no writes at all, which is what makes the silver build idempotent.

``compute_scd2_changes`` is a pure DataFrame function (unit-tested with
plain fixtures); ``apply_scd2`` is the thin catalog glue.
"""

from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import SCD_COLUMNS
from commerce_pipeline.merges import ensure_table, sync_columns

SCD_VALID_FROM, SCD_VALID_TO, SCD_IS_CURRENT = SCD_COLUMNS
_SCD_HASH = "_scd_hash"


def hash_tracked(df: DataFrame, tracked_columns: list) -> DataFrame:
    """Deterministic hash over the tracked attribute columns."""
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in tracked_columns]
    return df.withColumn(_SCD_HASH, F.md5(F.concat_ws("\x1f", *parts)))


def compute_scd2_changes(existing_current: DataFrame, incoming: DataFrame,
                          key: str, tracked_columns: list) -> dict:
    """Pure SCD2 diff between the current versions and an incoming snapshot.

    - new key, or tracked attributes changed -> row appears in ``to_insert``
      and its key in ``to_close`` (the previous version must be closed)
    - identical attributes -> no action (idempotent re-run)

    Incoming duplicates of the same key are collapsed to one row first.
    """
    incoming = incoming.dropDuplicates([key])

    existing = (
        hash_tracked(existing_current, tracked_columns)
        .select(F.col(key).alias("_scd_key"), F.col(_SCD_HASH).alias("_existing_hash"))
    )
    marked = hash_tracked(incoming, tracked_columns).withColumnRenamed(key, "_scd_key")
    joined = marked.join(existing, on="_scd_key", how="left")

    changed = joined.where(
        F.col("_existing_hash").isNull() | (F.col("_existing_hash") != F.col(_SCD_HASH))
    )
    n_changed = joined.where(
        F.col("_existing_hash").isNotNull() & (F.col("_existing_hash") != F.col(_SCD_HASH))
    ).count()
    n_new = joined.where(F.col("_existing_hash").isNull()).count()

    return {
        # natural column names, so versions can be appended straight into the
        # dimension table (its key column is `key`, not _scd_key)
        "to_insert": changed.drop("_existing_hash", _SCD_HASH).withColumnRenamed("_scd_key", key),
        "to_close": changed.select("_scd_key"),
        "new_versions": n_new,
        "changed_versions": n_changed,
    }


def apply_scd2(spark: SparkSession, target_table: str, incoming: DataFrame,
               key: str, tracked_columns: list) -> dict:
    """Merge an incoming dimension snapshot into *target_table* as SCD2.

    Idempotent: applying the same snapshot twice closes/inserts nothing the
    second time.
    """
    template = (
        incoming
        .withColumn(SCD_VALID_FROM, F.lit(None).cast("timestamp"))
        .withColumn(SCD_VALID_TO, F.lit(None).cast("timestamp"))
        .withColumn(SCD_IS_CURRENT, F.lit(False))
    )
    # ensure_table WRITES its df when (re)creating the table - pass an empty
    # template so a recreated dimension starts empty; the real versions are
    # appended below (a full template here would land placeholder rows).
    status = ensure_table(spark, target_table, template.limit(0),
                          required_cols=SCD_COLUMNS)
    if status == "exists":
        sync_columns(spark, target_table, template)

    existing_current = spark.table(target_table).where(F.col(SCD_IS_CURRENT))
    changes = compute_scd2_changes(existing_current, incoming, key, tracked_columns)
    stats = {
        "table": target_table,
        "table_status": status,
        "new_versions": changes["new_versions"],
        "changed_versions": changes["changed_versions"],
    }

    if changes["new_versions"] + changes["changed_versions"] > 0:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")

        changes["to_close"].createOrReplaceTempView("_scd2_close_src")
        spark.sql(
            f"MERGE INTO {target_table} AS t USING _scd2_close_src AS s "
            f"ON t.`{key}` = s.`_scd_key` AND t.`{SCD_IS_CURRENT}` "
            f"WHEN MATCHED THEN UPDATE SET "
            f"t.`{SCD_VALID_TO}` = CAST('{now}' AS TIMESTAMP), "
            f"t.`{SCD_IS_CURRENT}` = false"
        )

        versions = (
            changes["to_insert"]
            .withColumn(SCD_VALID_FROM, F.lit(now).cast("timestamp"))
            .withColumn(SCD_VALID_TO, F.lit(None).cast("timestamp"))
            .withColumn(SCD_IS_CURRENT, F.lit(True))
        )
        versions.write.mode("append").saveAsTable(target_table)

    stats["versions_total"] = spark.table(target_table).count()
    return stats
