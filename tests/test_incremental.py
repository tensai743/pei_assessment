"""Unit tests for the incremental / idempotent ingestion behaviours.

Covers silver's latest-per-key dedupe of the append-only bronze landing
zone, the SCD2 dimension logic, the quarantine content-hash key, and the
propagation of bronze rescued-data context into silver quarantine rows.
Everything runs on plain local DataFrames (no catalog tables needed).
"""

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

from commerce_pipeline.config import BRONZE_KEYS, RESCUED_DATA_COLUMN, SOURCE_FILES
from commerce_pipeline.merges import (
    MERGE_KEY_COLUMN, QUARANTINE_KEY_COLUMN, add_merge_key, add_quarantine_key,
    dedupe_latest_by_key,
)
from commerce_pipeline.quality import VIOLATION_COL
from commerce_pipeline.scd2 import compute_scd2_changes
from commerce_pipeline.silver import (
    _current_versions, build_dim_customers, build_dim_products, build_fact_orders,
    ensure_rescued_column,
)

TRACKED = ["customer_id", "customer_name", "city"]


# ---------------------------------------------------------------------------
# add_merge_key (dedupe key: business key with content-hash fallback)
# ---------------------------------------------------------------------------
#
# dedupe_latest_by_key (silver collapse of append-only bronze history)


def test_add_merge_key_uses_business_key_when_present(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["row_id", "x"])
    keyed = add_merge_key(df, "row_id")
    keys = {r["row_id"]: r[MERGE_KEY_COLUMN] for r in keyed.collect()}
    assert keys == {1: "1", 2: "2"}


def test_add_merge_key_falls_back_to_content_hash(spark):
    schema = StructType([StructField("row_id", LongType(), True),
                         StructField("x", StringType(), True)])
    df = spark.createDataFrame(
        [(None, "garbage"), (None, "garbage"), (None, "other-garbage")], schema)
    keyed = add_merge_key(df, "row_id")
    rows = keyed.collect()

    # identical bad rows share one stable key (re-ingest = update, not duplicate)
    assert rows[0][MERGE_KEY_COLUMN] == rows[1][MERGE_KEY_COLUMN]
    # different content gets a different key
    assert rows[0][MERGE_KEY_COLUMN] != rows[2][MERGE_KEY_COLUMN]
    # rescued fallback keys are recognisable
    assert all(r[MERGE_KEY_COLUMN].startswith("_rescued_") for r in rows)


def _with_ingested_at(df, ts):
    return df.withColumn("_ingested_at", F.lit(ts).cast("timestamp"))


def test_dedupe_latest_by_key_keeps_newest_copy(spark):
    df = spark.createDataFrame(
        [("C1", "Old Name"), ("C1", "New Name")],
        ["customer_id", "customer_name"],
    )
    old = _with_ingested_at(df.where(F.col("customer_name") == "Old Name"), "2026-01-01")
    new = _with_ingested_at(df.where(F.col("customer_name") == "New Name"), "2026-02-01")

    out = dedupe_latest_by_key(old.unionByName(new), "customer_id")
    assert out.count() == 1
    assert out.collect()[0]["customer_name"] == "New Name"
    assert MERGE_KEY_COLUMN not in out.columns  # helper column dropped again


def test_dedupe_latest_by_key_collapses_identical_keyless_rows(spark):
    schema = StructType([StructField("customer_id", StringType(), True),
                         StructField("customer_name", StringType(), True)])
    df = spark.createDataFrame(
        [(None, "same"), (None, "same"), (None, "other")], schema)
    out = dedupe_latest_by_key(_with_ingested_at(df, "2026-01-01"), "customer_id")
    # identical keyless rows collapse to one; different content survives
    assert out.count() == 2
    assert {r["customer_name"] for r in out.collect()} == {"same", "other"}


def test_dedupe_latest_by_key_tiebreak_is_deterministic(spark):
    df = spark.createDataFrame(
        [("C1", "first"), ("C1", "second")],
        ["customer_id", "customer_name"],
    )
    deduped = dedupe_latest_by_key(_with_ingested_at(df, "2026-01-01"), "customer_id")
    assert deduped.count() == 1  # tied timestamps still yield exactly one row
    picks = {
        dedupe_latest_by_key(_with_ingested_at(df, "2026-01-01"), "customer_id")
        .collect()[0]["customer_name"]
        for _ in range(3)
    }
    assert len(picks) == 1  # and the pick is stable across repeated runs


# ---------------------------------------------------------------------------
# add_quarantine_key (idempotent quarantine MERGE key)
# ---------------------------------------------------------------------------


def _quarantine_row(spark, payload, check, ingested):
    return spark.createDataFrame(
        [("C1", payload, check, ingested)],
        ["customer_id", "payload", "_check_x", "_ingested_at"],
    )


def test_add_quarantine_key_ignores_run_metadata_and_flags(spark):
    a = add_quarantine_key(_quarantine_row(spark, "bad", True, "2026-01-01"))
    b = add_quarantine_key(_quarantine_row(spark, "bad", False, "2026-02-02"))
    ka = a.collect()[0][QUARANTINE_KEY_COLUMN]
    kb = b.collect()[0][QUARANTINE_KEY_COLUMN]
    assert ka == kb  # only per-run metadata / rule flags differ -> same record


def test_add_quarantine_key_separates_different_failures(spark):
    a = add_quarantine_key(_quarantine_row(spark, "bad", True, "2026-01-01"))
    b = add_quarantine_key(_quarantine_row(spark, "different", True, "2026-01-01"))
    assert a.collect()[0][QUARANTINE_KEY_COLUMN] != b.collect()[0][QUARANTINE_KEY_COLUMN]


# ---------------------------------------------------------------------------
# SCD2 change detection
# ---------------------------------------------------------------------------


SCHEMA = StructType(
    [StructField("customer_id", StringType(), True),
     StructField("customer_name", StringType(), True),
     StructField("city", StringType(), True)]
)


def _dim(spark, *rows):
    return spark.createDataFrame(list(rows), SCHEMA)


def test_scd2_new_key_must_be_inserted(spark):
    existing = _dim(spark, ("C1", "Alice", "NY"))
    incoming = _dim(spark, ("C1", "Alice", "NY"), ("C2", "Bob", "LA"))
    changes = compute_scd2_changes(existing, incoming, "customer_id", TRACKED)
    assert changes["new_versions"] == 1
    assert changes["changed_versions"] == 0
    assert {r["customer_id"] for r in changes["to_insert"].collect()} == {"C2"}


def test_scd2_changed_attributes_close_and_reinsert(spark):
    existing = _dim(spark, ("C1", "Alice", "NY"))
    incoming = _dim(spark, ("C1", "Alice", "Boston"))
    changes = compute_scd2_changes(existing, incoming, "customer_id", TRACKED)
    assert changes["changed_versions"] == 1
    assert changes["new_versions"] == 0
    assert {r["_scd_key"] for r in changes["to_close"].collect()} == {"C1"}
    assert {r["customer_id"] for r in changes["to_insert"].collect()} == {"C1"}


def test_scd2_unchanged_rows_are_a_no_op(spark):
    """The idempotency contract: re-applying the same snapshot changes nothing."""
    existing = _dim(spark, ("C1", "Alice", "NY"), ("C2", "Bob", "LA"))
    incoming = _dim(spark, ("C2", "Bob", "LA"), ("C1", "Alice", "NY"))
    changes = compute_scd2_changes(existing, incoming, "customer_id", TRACKED)
    assert changes["new_versions"] == 0
    assert changes["changed_versions"] == 0
    assert changes["to_insert"].count() == 0


def test_scd2_null_attribute_changes_are_detected(spark):
    existing = _dim(spark, ("C1", "Alice", None))
    incoming = _dim(spark, ("C1", "Alice", "NY"))
    changes = compute_scd2_changes(existing, incoming, "customer_id", TRACKED)
    assert changes["changed_versions"] == 1


def test_scd2_incoming_duplicates_are_collapsed(spark):
    existing = _dim(spark)
    incoming = _dim(spark, ("C1", "Alice", "NY"), ("C1", "Alice", "Boston"))
    changes = compute_scd2_changes(existing, incoming, "customer_id", TRACKED)
    assert changes["new_versions"] == 1  # one version per key, not two


# ---------------------------------------------------------------------------
# Silver: rescued-data context propagation
# ---------------------------------------------------------------------------


def test_ensure_rescued_column_adds_null_when_absent(spark):
    df = spark.createDataFrame([("a",)], ["x"])
    out = ensure_rescued_column(df)
    assert RESCUED_DATA_COLUMN in out.columns
    assert out.collect()[0][RESCUED_DATA_COLUMN] is None
    # present column is left untouched
    df2 = spark.createDataFrame([(1,)], ["x"]).withColumn(RESCUED_DATA_COLUMN, F.lit("r"))
    assert ensure_rescued_column(df2).collect()[0][RESCUED_DATA_COLUMN] == "r"


def _dim_fixture(spark, with_rescued):
    customers = spark.createDataFrame(
        [("C1", "Pierre Wener", "p@mail.com", "555", "1 Main St", "Consumer",
          "United States", "Louisville", "Colorado", "80027", "West")],
        ["customer_id", "customer_name", "email", "phone", "address", "segment",
         "country", "city", "state", "postal_code", "region"],
    )
    products = spark.createDataFrame(
        [("FUR-CH-1", "Furniture", "Chairs", "Leather Task Chair", "New York", "81.882")],
        ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"],
    )
    if with_rescued:
        customers = customers.withColumn(RESCUED_DATA_COLUMN, F.lit(None).cast("string"))
        products = products.withColumn(RESCUED_DATA_COLUMN, F.lit(None).cast("string"))
    return customers, products


def _orders_with_rescued(spark):
    schema = StructType(
        [StructField("row_id", LongType(), True),
         StructField("order_id", StringType(), True),
         StructField("order_date", StringType(), True),
         StructField("ship_date", StringType(), True),
         StructField("ship_mode", StringType(), True),
         StructField("customer_id", StringType(), True),
         StructField("product_id", StringType(), True),
         StructField("price", DoubleType(), True),
         StructField("quantity", IntegerType(), True),
         StructField("discount", DoubleType(), True),
         StructField("profit", DoubleType(), True)]
    )
    df = spark.createDataFrame(
        [
            # clean row -> valid
            (1, "O-1", "21/8/2016", "25/8/2016", "Standard Class", "C1", "FUR-CH-1",
             573.17, 7, 0.3, 63.689),
            # every attribute is fine, but bronze rescued part of this row
            # (e.g. a non-numeric Quantity) -> must be quarantined, tagged,
            # and the rescue payload must ride along
            (2, "O-2", "23/9/2017", "29/9/2017", "First Class", "C1", "FUR-CH-1",
             17.0, 4, 0.7, -14.926),
        ],
        schema,
    )
    rescue = F.when(F.col("row_id") == 2, F.lit('{"Quantity": "ten"}')).otherwise(F.lit(None).cast("string"))
    return df.withColumn(RESCUED_DATA_COLUMN, rescue)


def test_rescued_bronze_rows_quarantine_with_payload(spark):
    customers, products = _dim_fixture(spark, with_rescued=False)
    result = build_fact_orders(_orders_with_rescued(spark), customers, products)

    assert result["valid"].count() == 1
    quarantined = {r["row_id"]: r for r in result["quarantined"].collect()}
    assert set(quarantined) == {2}
    assert "rescued_data_empty" in quarantined[2][VIOLATION_COL]
    # bronze context travels into the quarantine row for debugging
    assert quarantined[2][RESCUED_DATA_COLUMN] == '{"Quantity": "ten"}'


def test_fact_rules_still_quarantine_without_rescued_context(spark):
    """Fixtures without a _rescued_data column behave exactly as before
    (the column is normalised to NULL, the rescue rule passes)."""
    customers, products = _dim_fixture(spark, with_rescued=False)
    result = build_fact_orders(_orders_with_rescued(spark).drop(RESCUED_DATA_COLUMN),
                               customers, products)
    assert result["valid"].count() == 2
    assert result["quarantined"].count() == 0


def test_dim_rescued_rows_quarantine(spark):
    df = spark.createDataFrame(
        [("C1", "Pierre Wener", "p@mail.com", "555", "1 Main St", "Consumer",
          "United States", "Louisville", "Colorado", "80027", "West")],
        ["customer_id", "customer_name", "email", "phone", "address", "segment",
         "country", "city", "state", "postal_code", "region"],
    ).withColumn(RESCUED_DATA_COLUMN, F.lit('{"Phone": "n/a"}'))
    result = build_dim_customers(df)
    assert result["valid"].count() == 0
    assert result["quarantined"].count() == 1
    assert "rescued_data_empty" in result["quarantined"].collect()[0][VIOLATION_COL]


# ---------------------------------------------------------------------------
# SCD2-aware fact enrichment
# ---------------------------------------------------------------------------


def test_current_versions_filters_scd2_history(spark):
    dim = spark.createDataFrame(
        [("C1", "Alice", True), ("C1", "Ally", False), ("C2", "Bob", True)],
        ["customer_id", "customer_name", "scd_is_current"],
    )
    current = _current_versions(dim)
    rows = {r["customer_id"]: r["customer_name"] for r in current.collect()}
    assert rows == {"C1": "Alice", "C2": "Bob"}


def test_current_versions_passes_plain_dims_through(spark):
    dim = spark.createDataFrame([("C1", "Alice")], ["customer_id", "customer_name"])
    assert _current_versions(dim).count() == 1


def test_fact_joins_only_current_dimension_versions(spark):
    base = spark.createDataFrame(
        [("C1", "Pierre Wener", "p@mail.com", "555", "1 Main St", "Consumer",
          "United States", "Louisville", "Colorado", "80027", "West")],
        ["customer_id", "customer_name", "email", "phone", "address", "segment",
         "country", "city", "state", "postal_code", "region"],
    )
    old = base.withColumn("customer_name", F.lit("Old Name")) \
              .withColumn("scd_is_current", F.lit(False))
    new = base.withColumn("scd_is_current", F.lit(True))
    dim = old.unionByName(new)

    _, products = _dim_fixture(spark, with_rescued=False)
    orders = _orders_with_rescued(spark).drop(RESCUED_DATA_COLUMN)
    result = build_fact_orders(orders, dim, products)
    rows = {r["row_id"]: r for r in result["valid"].collect()}
    assert all(r["customer_name"] == "Pierre Wener" for r in rows.values())


# ---------------------------------------------------------------------------
# Configuration of the incremental ingestion
# ---------------------------------------------------------------------------


def test_bronze_keys_and_partitions_are_configured():
    assert set(BRONZE_KEYS) == {"orders", "products", "customers"}
    assert BRONZE_KEYS["orders"] == "row_id"
    assert SOURCE_FILES["orders"]["schema_hints"]  # typed ingestion for orders
    assert SOURCE_FILES["products"]["schema_hints"]  # typed price for products
    assert "schema_hints" not in SOURCE_FILES["customers"]  # excel: rules catch it