"""Gold layer: business aggregates and SQL reporting views.

All aggregates are computed from the silver fact table. The single
profit_aggregate table (gold schema from ``config``) is grouped by
year / category / sub-category / customer; the four required SQL reports
(task 5) are exposed as views over it.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import GOLD_TABLES, GOLD_VIEWS


def build_profit_aggregate(fact_orders: DataFrame) -> DataFrame:
    """Profit aggregated by Year, Product Category, Product Sub-Category, Customer."""
    return (
        fact_orders.groupBy("order_year", "category", "sub_category", "customer_id", "customer_name")
        .agg(
            F.round(F.sum("profit"), 2).alias("total_profit"),
            F.count("*").alias("line_items"),
            F.countDistinct("order_id").alias("orders"),
        )
        .orderBy("order_year", "category", "sub_category", "customer_name")
    )


def create_gold_views(spark: SparkSession) -> None:
    """Create the four SQL aggregate views required by task 5."""
    agg = GOLD_TABLES["profit_aggregate"]
    views = {
        GOLD_VIEWS["profit_by_year"]: f"""
            SELECT order_year AS year, ROUND(SUM(total_profit), 2) AS total_profit,
                   SUM(orders) AS orders
            FROM {agg} GROUP BY order_year ORDER BY order_year
        """,
        GOLD_VIEWS["profit_by_year_category"]: f"""
            SELECT order_year AS year, category, ROUND(SUM(total_profit), 2) AS total_profit
            FROM {agg} GROUP BY order_year, category
            ORDER BY order_year, category
        """,
        GOLD_VIEWS["profit_by_customer"]: f"""
            SELECT customer_id, customer_name, ROUND(SUM(total_profit), 2) AS total_profit,
                   SUM(orders) AS orders
            FROM {agg} GROUP BY customer_id, customer_name
            ORDER BY total_profit DESC
        """,
        GOLD_VIEWS["profit_by_customer_year"]: f"""
            SELECT order_year AS year, customer_id, customer_name,
                   ROUND(SUM(total_profit), 2) AS total_profit
            FROM {agg} GROUP BY order_year, customer_id, customer_name
            ORDER BY order_year, total_profit DESC
        """,
    }
    for view_name, query in views.items():
        spark.sql(f"CREATE OR REPLACE VIEW {view_name} AS {query}")


def run_gold(spark: SparkSession, fact_orders: DataFrame) -> dict:
    agg_df = build_profit_aggregate(fact_orders)
    (
        agg_df.write.mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(GOLD_TABLES["profit_aggregate"])
    )
    create_gold_views(spark)
    return {"aggregate": spark.table(GOLD_TABLES["profit_aggregate"])}
