"""Unit tests for the bronze layer."""

from commerce_pipeline.bronze import (
    add_ingestion_metadata,
    sanitize_column_name,
    sanitize_column_names,
)
from commerce_pipeline.config import SOURCE_FILES


def test_sanitize_column_name_normalises_source_headers():
    assert sanitize_column_name("Customer ID") == "customer_id"
    assert sanitize_column_name("Sub-Category") == "sub_category"
    assert sanitize_column_name("Price per product") == "price_per_product"
    assert sanitize_column_name("email") == "email"


def test_sanitize_column_names_renames_all_columns(spark):
    df = spark.createDataFrame([("a", 1)], ["Customer ID", "Order Date"])
    assert sanitize_column_names(df).columns == ["customer_id", "order_date"]


def test_add_ingestion_metadata_tags_source_and_time(spark):
    df = spark.createDataFrame([("a", 1)], ["value", "n"])
    tagged = add_ingestion_metadata(df, "orders")

    assert "_source_file" in tagged.columns and "_ingested_at" in tagged.columns
    row = tagged.collect()[0]
    assert row["_source_file"] == SOURCE_FILES["orders"]["path"]
    assert row["_ingested_at"] is not None
    # original columns untouched
    assert tagged.columns[:2] == ["value", "n"]


def test_all_sources_are_configured():
    assert set(SOURCE_FILES.keys()) == {"orders", "products", "customers"}
    for name, cfg in SOURCE_FILES.items():
        assert cfg["path"], f"{name} missing path"
        assert cfg["format"], f"{name} missing format"
