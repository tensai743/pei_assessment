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

from commerce_pipeline.config import BRONZE_TABLES
from commerce_pipeline.quality import SchemaError, apply_rules, enforce_schema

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


def _rename(df: DataFrame, mapping: dict) -> DataFrame:
    missing = [c for c in mapping if c not in df.columns]
    if missing:
        raise SchemaError(f"Missing expected source column(s): {missing}")
    return df.select(*[F.col(src).alias(tgt) for src, tgt in mapping.items()])


# ---------------------------------------------------------------------------
# Data rules (constraints) per dataset
# ---------------------------------------------------------------------------

CUSTOMER_RULES = [
    {"name": "customer_id_not_null", "expression": "customer_id IS NOT NULL AND trim(customer_id) != ''"},
    {"name": "customer_name_not_null", "expression": "customer_name IS NOT NULL AND trim(customer_name) != ''"},
]

PRODUCT_RULES = [
    {"name": "product_id_not_null", "expression": "product_id IS NOT NULL AND trim(product_id) != ''"},
    {"name": "category_not_null", "expression": "category IS NOT NULL AND trim(category) != ''"},
    {"name": "unit_price_not_null", "expression": "unit_price IS NOT NULL"},
    {"name": "unit_price_non_negative", "expression": "unit_price >= 0"},
]

ORDER_RULES = [
    {"name": "order_id_not_null", "expression": "order_id IS NOT NULL AND trim(order_id) != ''"},
    {"name": "customer_id_not_null", "expression": "customer_id IS NOT NULL AND trim(customer_id) != ''"},
    {"name": "product_id_not_null", "expression": "product_id IS NOT NULL AND trim(product_id) != ''"},
    {"name": "order_date_not_null", "expression": "order_date IS NOT NULL"},
    {"name": "quantity_positive", "expression": "quantity IS NOT NULL AND quantity > 0"},
    {"name": "discount_in_range", "expression": "discount IS NOT NULL AND discount >= 0 AND discount <= 1"},
    {"name": "profit_not_null", "expression": "profit IS NOT NULL"},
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
    typed = enforce_schema(_rename(raw_customers, CUSTOMER_RENAME), CUSTOMERS_SCHEMA)
    typed = clean_whitespace(typed, ["customer_name", "email", "city", "state", "address"])
    valid, quarantined, stats = apply_rules(typed, CUSTOMER_RULES)
    return {"valid": valid, "quarantined": quarantined, "stats": stats}


def build_dim_products(raw_products: DataFrame) -> dict:
    """Enriched product dimension with quality checks."""
    typed = enforce_schema(_rename(raw_products, PRODUCT_RENAME), PRODUCTS_SCHEMA)
    typed = clean_whitespace(typed, ["product_name", "category", "sub_category"])
    valid, quarantined, stats = apply_rules(typed, PRODUCT_RULES)
    return {"valid": valid, "quarantined": quarantined, "stats": stats}


def build_fact_orders(raw_orders: DataFrame, dim_customers: DataFrame, dim_products: DataFrame) -> dict:
    """Enriched order-line fact:

    - profit rounded to 2 decimal places
    - customer name and country joined in
    - product category and sub-category joined in
    - order/ship dates parsed, order_year derived
    """
    typed = enforce_schema(_rename(raw_orders, ORDER_RENAME), ORDER_LINE_SCHEMA)
    typed = parse_dates(typed, ["order_date", "ship_date"])
    typed = typed.withColumn("profit", F.round("profit", 2))

    fact = (
        typed.join(
            dim_customers.select(
                "customer_id",
                F.col("customer_name").alias("customer_name"),
                F.col("country").alias("country"),
            ),
            on="customer_id",
            how="left",
        )
        .join(
            dim_products.select(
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
# Runner: build dims + fact and persist (valid -> silver table, bad -> quarantine)
# ---------------------------------------------------------------------------


def _persist_valid_and_quarantine(valid: DataFrame, quarantined: DataFrame,
                                  valid_table: str, quarantine_table: str) -> None:
    (
        valid.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(valid_table)
    )
    (
        quarantined.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(quarantine_table)
    )


def run_silver(spark: SparkSession) -> dict:
    """Build and persist the three silver tables from the bronze tables."""
    from commerce_pipeline.config import QUARANTINE_TABLES, SILVER_TABLES

    results = {}

    customers = build_dim_customers(spark.table(BRONZE_TABLES["customers"]))
    _persist_valid_and_quarantine(
        customers["valid"], customers["quarantined"],
        SILVER_TABLES["customers"], QUARANTINE_TABLES["customers"],
    )

    products = build_dim_products(spark.table(BRONZE_TABLES["products"]))
    _persist_valid_and_quarantine(
        products["valid"], products["quarantined"],
        SILVER_TABLES["products"], QUARANTINE_TABLES["products"],
    )

    fact = build_fact_orders(
        spark.table(BRONZE_TABLES["orders"]),
        spark.table(SILVER_TABLES["customers"]),
        spark.table(SILVER_TABLES["products"]),
    )
    _persist_valid_and_quarantine(
        fact["valid"], fact["quarantined"],
        SILVER_TABLES["orders"], QUARANTINE_TABLES["orders"],
    )

    results = {
        "customers": customers["stats"],
        "products": products["stats"],
        "orders": fact["stats"],
    }
    return results
