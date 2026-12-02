"""Unit tests for the gold aggregation layer."""

from pyspark.sql import functions as F

from commerce_pipeline.gold import build_profit_aggregate


def fact_orders(spark):
    return spark.createDataFrame(
        [
            # 2016 / Furniture / Chairs / C1 -> 100.00
            ("O-1", 2016, "Furniture", "Chairs", "C1", "Alice", 100.00),
            # 2016 / Furniture / Chairs / C1 -> 0.5  (same group, sums to 100.50)
            ("O-2", 2016, "Furniture", "Chairs", "C1", "Alice", 0.50),
            # 2016 / Technology / Accessories / C2 -> 25.25
            ("O-3", 2016, "Technology", "Accessories", "C2", "Bob", 25.25),
            # 2017 / Furniture / Chairs / C1 -> 10.10
            ("O-4", 2017, "Furniture", "Chairs", "C1", "Alice", 10.10),
        ],
        ["order_id", "order_year", "category", "sub_category", "customer_id", "customer_name", "profit"],
    )


def test_profit_aggregate_groups_by_year_category_subcategory_customer(spark):
    agg = build_profit_aggregate(fact_orders(spark))
    rows = {
        (r["order_year"], r["category"], r["sub_category"], r["customer_id"]): r["total_profit"]
        for r in agg.collect()
    }
    assert rows[(2016, "Furniture", "Chairs", "C1")] == 100.50
    assert rows[(2016, "Technology", "Accessories", "C2")] == 25.25
    assert rows[(2017, "Furniture", "Chairs", "C1")] == 10.10
    assert len(rows) == 3


def test_profit_aggregate_counts_orders_and_line_items(spark):
    agg = build_profit_aggregate(fact_orders(spark))
    row = (
        agg.where((F.col("order_year") == 2016) & (F.col("customer_id") == "C1"))
        .collect()[0]
    )
    assert row["line_items"] == 2
    assert row["orders"] == 2  # O-1 and O-2 are distinct order ids


def test_profit_by_year_reaggregation_matches_manual_sum(spark):
    """The SQL 'profit by year' report is a re-aggregation of the gold table.
    Verify it against a direct sum over the fact."""
    fact = fact_orders(spark)
    agg = build_profit_aggregate(fact)

    from_fact = fact.groupBy("order_year").agg(F.round(F.sum("profit"), 2).alias("expected"))
    from_agg = (
        agg.groupBy("order_year").agg(F.round(F.sum("total_profit"), 2).alias("actual"))
    )
    joined = from_fact.join(from_agg, on="order_year")
    assert joined.where(F.col("expected") != F.col("actual")).count() == 0
