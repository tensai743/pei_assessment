"""Silver layer: schema enforcement, cleansing, enrichment and constraints.

Every silver build follows the same contract:

1. ``enforce_schema``  - explicit StructType, try_cast so malformed values
   become NULL instead of failing the job; missing columns fail fast.
2. cleanse             - normalise whitespace, parse dates (dd/M/yyyy).
3. ``apply_rules``     - not-null keys, value ranges, referential checks.
   Invalid rows are quarantined (never silently dropped), tagged with the
   rules they failed.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from commerce_pipeline.config import (
    BRONZE_KEYS,
    BRONZE_PARTITION_COLUMNS,
    BRONZE_TABLES,
    ORDER_DATE_FORMAT,
    QUARANTINE_KEY_COLUMN,
    QUARANTINE_TABLES,
    RESCUED_DATA_COLUMN,
    SILVER_TABLES,
)
from commerce_pipeline.merges import (
    add_quarantine_key,
    dedupe_latest_by_key,
    ensure_table,
    merge_upsert,
)
from commerce_pipeline.quality import SchemaError, apply_rules, enforce_schema
from commerce_pipeline.scd2 import SCD_IS_CURRENT, apply_scd2

# Bronze context columns that ride along to silver quarantine rows (the
# rescued-data payload plus file lineage from bronze ingestion).
CONTEXT_COLUMNS = (RESCUED_DATA_COLUMN, "_source_file", "_ingested_at")

# ---------------------------------------------------------------------------
# Explicit schemas (schema enforcement / drift detection)
# ---------------------------------------------------------------------------

CUSTOMERS_SCHEMA = StructType(
    [
        StructField("customer_id", StringType(), True),
        StructField("customer_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("phone", StringType(), True),
        StructField("address", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("country", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("postal_code", StringType(), True),
        StructField("region", StringType(), True),
    ]
)

PRODUCTS_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("sub_category", StringType(), True),
        StructField("product_name", StringType(), True),
        StructField("state", StringType(), True),
        StructField("unit_price", DoubleType(), True),
    ]
)

ORDER_LINE_SCHEMA = StructType(
    [
        StructField("row_id", LongType(), True),
        StructField("order_id", StringType(), True),
        StructField("order_date", StringType(), True),
        StructField("ship_date", StringType(), True),
        StructField("ship_mode", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("discount", DoubleType(), True),
        StructField("profit", DoubleType(), True),
    ]
)

# Column renames: bronze column (names sanitised by the bronze layer) ->
# silver column. Keys must match the sanitised bronze schema exactly so that
# unexpected renames upstream fail fast instead of silently producing NULLs.
CUSTOMER_RENAME = {
    "customer_id": "customer_id",
    "customer_name": "customer_name",
    "email": "email",
    "phone": "phone",
    "address": "address",
    "segment": "segment",
    "country": "country",
    "city": "city",
    "state": "state",
    "postal_code": "postal_code",
    "region": "region",
}

PRODUCT_RENAME = {
    "product_id": "product_id",
    "category": "category",
    "sub_category": "sub_category",
    "product_name": "product_name",
    "state": "state",
    "price_per_product": "unit_price",
}

ORDER_RENAME = {
    "row_id": "row_id",
    "order_id": "order_id",
    "order_date": "order_date",
    "ship_date": "ship_date",
    "ship_mode": "ship_mode",
    "customer_id": "customer_id",
    "product_id": "product_id",
    "price": "price",
    "quantity": "quantity",
    "discount": "discount",
    "profit": "profit",
}


def _rename(df: DataFrame, mapping: dict, passthrough: tuple = ()) -> DataFrame:
    missing = [c for c in mapping if c not in df.columns]
    if missing:
        raise SchemaError(f"Missing expected source column(s): {missing}")
    selects = [F.col(src).alias(tgt) for src, tgt in mapping.items()]
    selects += [F.col(c) for c in passthrough if c in df.columns and c not in mapping]
    return df.select(*selects)


def ensure_rescued_column(df: DataFrame) -> DataFrame:
    """Normalise ``_rescued_data`` to NULL when the source has none (Excel,
    local test fixtures) so the rescue rule can be evaluated everywhere."""
    if RESCUED_DATA_COLUMN not in df.columns:
        return df.withColumn(RESCUED_DATA_COLUMN, F.lit(None).cast("string"))
    return df


# ---------------------------------------------------------------------------
# Data rules (constraints) per dataset
# ---------------------------------------------------------------------------

CUSTOMER_RULES = [
    {"name": "customer_id_not_null", "expression": "customer_id IS NOT NULL AND trim(customer_id) != ''"},
    {"name": "customer_name_not_null", "expression": "customer_name IS NOT NULL AND trim(customer_name) != ''"},
    # rows whose values were rescued at bronze ingestion (unparseable)
    {"name": "rescued_data_empty", "expression": f"{RESCUED_DATA_COLUMN} IS NULL"},
]

PRODUCT_RULES = [
    {"name": "product_id_not_null", "expression": "product_id IS NOT NULL AND trim(product_id) != ''"},
    {"name": "category_not_null", "expression": "category IS NOT NULL AND trim(category) != ''"},
    {"name": "unit_price_not_null", "expression": "unit_price IS NOT NULL"},
    {"name": "unit_price_non_negative", "expression": "unit_price >= 0"},
    {"name": "rescued_data_empty", "expression": f"{RESCUED_DATA_COLUMN} IS NULL"},
]

ORDER_RULES = [
    # row_id is the fact MERGE key - without it a row could not be upserted
    # idempotently, so it is enforced here like any other constraint.
    {"name": "row_id_not_null", "expression": "row_id IS NOT NULL"},
    {"name": "order_id_not_null", "expression": "order_id IS NOT NULL AND trim(order_id) != ''"},
    {"name": "customer_id_not_null", "expression": "customer_id IS NOT NULL AND trim(customer_id) != ''"},
    {"name": "product_id_not_null", "expression": "product_id IS NOT NULL AND trim(product_id) != ''"},
    {"name": "order_date_not_null", "expression": "order_date IS NOT NULL"},
    {"name": "quantity_positive", "expression": "quantity IS NOT NULL AND quantity > 0"},
    {"name": "discount_in_range", "expression": "discount IS NOT NULL AND discount >= 0 AND discount <= 1"},
    {"name": "profit_not_null", "expression": "profit IS NOT NULL"},
    # bronze rescue context: rows whose values were rescued at ingestion
    {"name": "rescued_data_empty", "expression": f"{RESCUED_DATA_COLUMN} IS NULL"},
]


# ---------------------------------------------------------------------------
# Cleansing helpers
# ---------------------------------------------------------------------------


def clean_whitespace(df: DataFrame, columns: list) -> DataFrame:
    """Collapse repeated whitespace and trim (fixes dirty values such as
    'Ad.       ..am Hart')."""
    for column in columns:
        df = df.withColumn(column, F.trim(F.regexp_replace(F.col(column), r"\s+", " ")))
    return df


def parse_dates(df: DataFrame, columns: list, fmt: str = "d/M/yyyy") -> DataFrame:
    """Parse dd/M/yyyy strings; try_to_date returns NULL for invalid input
    (instead of raising under ANSI mode) so bad rows quarantine via rules."""
    for column in columns:
        df = df.withColumn(column, F.expr(f"try_to_date(`{column}`, '{fmt}')"))
    return df


# ---------------------------------------------------------------------------
# Dimension / fact builders (pure functions - unit-testable without tables)
# ---------------------------------------------------------------------------


def build_dim_customers(raw_customers: DataFrame) -> dict:
    """Enriched customer dimension with quality checks."""
    typed = enforce_schema(
        _rename(raw_customers, CUSTOMER_RENAME, passthrough=CONTEXT_COLUMNS),
        CUSTOMERS_SCHEMA, passthrough=CONTEXT_COLUMNS,
    )
    typed = clean_whitespace(typed, ["customer_name", "email", "city", "state", "address"])
    typed = ensure_rescued_column(typed)
    valid, quarantined, stats = apply_rules(typed, CUSTOMER_RULES)
    # dimension contract: natural columns only (context stays in quarantine)
    valid = valid.select(*CUSTOMERS_SCHEMA.fieldNames())
    return {"valid": valid, "quarantined": quarantined, "stats": stats}


def build_dim_products(raw_products: DataFrame) -> dict:
    """Enriched product dimension with quality checks."""
    typed = enforce_schema(
        _rename(raw_products, PRODUCT_RENAME, passthrough=CONTEXT_COLUMNS),
        PRODUCTS_SCHEMA, passthrough=CONTEXT_COLUMNS,
    )
    typed = clean_whitespace(typed, ["product_name", "category", "sub_category"])
    typed = ensure_rescued_column(typed)
    valid, quarantined, stats = apply_rules(typed, PRODUCT_RULES)
    valid = valid.select(*PRODUCTS_SCHEMA.fieldNames())
    return {"valid": valid, "quarantined": quarantined, "stats": stats}


def _current_versions(dim: DataFrame) -> DataFrame:
    """Only the currently-valid SCD2 dimension versions; plain (fixture)
    dimensions without the SCD2 bookkeeping column pass through untouched."""
    if SCD_IS_CURRENT in dim.columns:
        return dim.where(F.col(SCD_IS_CURRENT))
    return dim


def build_fact_orders(raw_orders: DataFrame, dim_customers: DataFrame, dim_products: DataFrame) -> dict:
    """Enriched order-line fact:

    - profit rounded to 2 decimal places
    - customer name and country joined in (current SCD2 version)
    - product category and sub-category joined in (current SCD2 version)
    - order/ship dates parsed, order_year derived
    """
    typed = enforce_schema(
        _rename(raw_orders, ORDER_RENAME, passthrough=CONTEXT_COLUMNS),
        ORDER_LINE_SCHEMA, passthrough=CONTEXT_COLUMNS,
    )
    typed = parse_dates(typed, ["order_date", "ship_date"])
    typed = typed.withColumn("profit", F.round("profit", 2))
    typed = ensure_rescued_column(typed)

    fact = (
        typed.join(
            _current_versions(dim_customers).select(
                "customer_id",
                F.col("customer_name").alias("customer_name"),
                F.col("country").alias("country"),
            ),
            on="customer_id",
            how="left",
        )
        .join(
            _current_versions(dim_products).select(
                "product_id",
                F.col("category").alias("category"),
                F.col("sub_category").alias("sub_category"),
                F.col("product_name").alias("product_name"),
            ),
            on="product_id",
            how="left",
        )
        .withColumn("order_year", F.year("order_date"))
    )

    referential_rules = ORDER_RULES + [
        {"name": "customer_matched", "expression": "customer_name IS NOT NULL"},
        {"name": "product_matched", "expression": "category IS NOT NULL AND sub_category IS NOT NULL"},
    ]
    valid, quarantined, stats = apply_rules(fact, referential_rules)

    columns = [
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "customer_name", "country",
        "product_id", "product_name", "category", "sub_category",
        "price", "quantity", "discount", "profit", "order_year",
    ]
    return {"valid": valid.select(*columns), "quarantined": quarantined, "stats": stats}


# ---------------------------------------------------------------------------
# Runner: SCD2 dimensions, idempotent MERGE fact and quarantines
# ---------------------------------------------------------------------------


def _persist_quarantine(spark: SparkSession, quarantine_table: str,
                        quarantined: DataFrame) -> None:
    """Idempotently MERGE quarantined rows on a content hash.

    The same failing row (including its bronze rescue context and rule
    tags) updates the same quarantine record on every re-run instead of
    appending duplicates; newly-failing rows insert.
    """
    if quarantined.isEmpty():
        return
    keyed = add_quarantine_key(quarantined)
    ensure_table(spark, quarantine_table, keyed,
                required_cols=[QUARANTINE_KEY_COLUMN])
    merge_upsert(spark, quarantine_table, keyed, on=QUARANTINE_KEY_COLUMN)


def run_silver(spark: SparkSession, since: str = None) -> dict:
    """Build and persist the silver layer from the bronze tables.

    - every bronze dataset is first collapsed to the LATEST row per
      business key (bronze is an append-only landing zone)
    - dimensions are merged as SCD Type 2 (history preserved, unchanged
      rows untouched - idempotent)
    - the fact is an idempotent MERGE upsert on row_id, partitioned by
      order_date
    - quarantines are idempotent content-hash MERGEs carrying the bronze
      rescue context (_rescued_data / _source_file)

    ``since`` (a DATE string such as '2016-01-01') restricts order
    processing to orders from that date on - a targeted backfill thanks to
    the bronze order-date partitioning. Dimensions always process in full.
    """
    results = {}

    customers = build_dim_customers(
        dedupe_latest_by_key(spark.table(BRONZE_TABLES["customers"]),
                             BRONZE_KEYS["customers"])
    )
    results["customers"] = {
        **customers["stats"],
        "scd": apply_scd2(
            spark, SILVER_TABLES["customers"], customers["valid"],
            key="customer_id", tracked_columns=CUSTOMERS_SCHEMA.fieldNames(),
        ),
    }
    _persist_quarantine(spark, QUARANTINE_TABLES["customers"], customers["quarantined"])

    products = build_dim_products(
        dedupe_latest_by_key(spark.table(BRONZE_TABLES["products"]),
                             BRONZE_KEYS["products"])
    )
    results["products"] = {
        **products["stats"],
        "scd": apply_scd2(
            spark, SILVER_TABLES["products"], products["valid"],
            key="product_id", tracked_columns=PRODUCTS_SCHEMA.fieldNames(),
        ),
    }
    _persist_quarantine(spark, QUARANTINE_TABLES["products"], products["quarantined"])

    raw_orders = dedupe_latest_by_key(
        spark.table(BRONZE_TABLES["orders"]), BRONZE_KEYS["orders"]
    )
    if since:
        raw_orders = raw_orders.where(
            F.col(BRONZE_PARTITION_COLUMNS["orders"]) >= F.lit(since).cast("date")
        )
    fact = build_fact_orders(
        raw_orders,
        spark.table(SILVER_TABLES["customers"]),
        spark.table(SILVER_TABLES["products"]),
    )
    ensure_table(spark, SILVER_TABLES["orders"], fact["valid"],
                 partition_by="order_date")
    merge_upsert(
        spark, SILVER_TABLES["orders"], fact["valid"], on="row_id",
        predicate=f"t.order_date >= CAST('{since}' AS DATE)" if since else None,
    )
    _persist_quarantine(spark, QUARANTINE_TABLES["orders"], fact["quarantined"])

    results["orders"] = {
        **fact["stats"],
        "rows_in_fact": spark.table(SILVER_TABLES["orders"]).count(),
    }
    return results
