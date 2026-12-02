"""Unit tests for the schema-enforcement and rule-engine framework."""

import pytest
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from commerce_pipeline.quality import (
    VIOLATION_COL,
    SchemaError,
    apply_rules,
    enforce_schema,
)


PRICE_SCHEMA = StructType(
    [StructField("product_id", StringType(), True), StructField("price", DoubleType(), True)]
)


def test_enforce_schema_casts_types(spark):
    # No explicit schema: the source arrives as strings; enforce_schema must cast.
    df = spark.createDataFrame(
        [("P1", "81.882"), ("P2", "72.99")], ["product_id", "price"]
    )
    typed = enforce_schema(df, PRICE_SCHEMA)
    assert dict(typed.dtypes)["price"] == "double"
    assert [r["price"] for r in typed.orderBy("product_id").collect()] == [81.882, 72.99]


def test_enforce_schema_bad_cast_becomes_null_not_error(spark):
    df = spark.createDataFrame([("P1", "not-a-number")], ["product_id", "price"])
    typed = enforce_schema(df, PRICE_SCHEMA)
    assert typed.collect()[0]["price"] is None


def test_enforce_schema_missing_column_fails_fast(spark):
    df = spark.createDataFrame([("P1", "1.0")], ["product_id", "unit_price"])
    with pytest.raises(SchemaError):
        enforce_schema(df, PRICE_SCHEMA)


RULES = [
    {"name": "id_not_null", "expression": "product_id IS NOT NULL"},
    {"name": "price_positive", "expression": "price >= 0"},
]


def test_apply_rules_splits_valid_and_quarantine(spark):
    df = spark.createDataFrame(
        [("P1", 10.0), ("P2", -5.0), (None, 3.0)], schema=PRICE_SCHEMA
    )
    valid, quarantined, stats = apply_rules(df, RULES)

    assert valid.count() == 1
    assert valid.collect()[0]["product_id"] == "P1"
    assert VIOLATION_COL not in valid.columns

    assert quarantined.count() == 2
    violations = {r["product_id"]: set(r[VIOLATION_COL]) for r in quarantined.collect()}
    assert violations["P2"] == {"price_positive"}
    assert violations[None] == {"id_not_null"}

    assert stats["valid_rows"] == 1
    assert stats["quarantined_rows"] == 2


def test_apply_rules_null_expression_is_a_violation(spark):
    # try_cast failures surface as NULLs; NULL must quarantine, not pass.
    df = spark.createDataFrame([("P1", None)], schema=PRICE_SCHEMA)
    valid, quarantined, _ = apply_rules(df, RULES)
    assert valid.count() == 0
    assert quarantined.collect()[0][VIOLATION_COL] == ["price_positive"]


def test_apply_rules_empty_rules_pass_everything(spark):
    df = spark.createDataFrame([("P1", 1.0)], schema=PRICE_SCHEMA)
    valid, quarantined, stats = apply_rules(df, [])
    assert valid.count() == 1 and quarantined.count() == 0
