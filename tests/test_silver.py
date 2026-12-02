"""Unit tests for the silver layer: cleansing, enrichment, constraints.

Fixtures use the SANITISED bronze column naming (bronze normalises source
columns such as 'Customer ID' to customer_id before silver reads them) and
declare explicit schemas (Spark cannot infer types for rows containing NULL).
"""

from pyspark.sql.types import (
    DoubleType, IntegerType, LongType, StringType, StructField, StructType,
)

from commerce_pipeline.quality import VIOLATION_COL
from commerce_pipeline.silver import build_dim_customers, build_dim_products, build_fact_orders


CUSTOMERS_FIXTURE_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in
     ["customer_id", "customer_name", "email", "phone", "address", "segment",
      "country", "city", "state", "postal_code", "region"]]
)

PRODUCTS_FIXTURE_SCHEMA = StructType(
    [StructField(name, StringType(), True) for name in
     ["product_id", "category", "sub_category", "product_name", "state", "price_per_product"]]
)

ORDERS_FIXTURE_SCHEMA = StructType(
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


# ---------------------------------------------------------------------------
# Fixtures (small datasets in the sanitised bronze column naming)
# ---------------------------------------------------------------------------


def raw_customers(spark):
    return spark.createDataFrame(
        [
            # normal customer
            ("C1", "Pierre   Wener", "p@mail.com", "555", "1 Main St", "Consumer",
             "United States", "Louisville", "Colorado", "80027", "West"),
            # dirty whitespace name - must be cleaned
            ("C2", "Ad.       ..am    Hart", "a@mail.com", "556", "2 Oak Ave", "Corporate",
             "United States", "Columbus", "Ohio", "43229", "East"),
            # missing customer_id - must be quarantined
            (None, "Ghost User", "g@mail.com", "557", "3 Elm Rd", "Consumer",
             "United States", "Denver", "Colorado", "80014", "West"),
            # missing name - must be quarantined
            ("C4", None, "x@mail.com", "558", "4 Pine St", "Home Office",
             "United States", "Chicago", "Illinois", "60653", "Central"),
        ],
        schema=CUSTOMERS_FIXTURE_SCHEMA,
    )


def raw_products(spark):
    return spark.createDataFrame(
        [
            ("FUR-CH-1", "Furniture", "Chairs", "Leather Task Chair", "New York", "81.882"),
            ("TEC-AC-1", "Technology", "Accessories", "USB Flash Drive", "Oklahoma", "72.99"),
            # negative price -> quarantined
            ("OFF-BI-1", "Office Supplies", "Binders", "Recycled Binders", "Colorado", "-4.25"),
            # unparseable price -> NULL -> quarantined
            ("OFF-PA-1", "Office Supplies", "Paper", "Xerox 1957", "Florida", "n/a"),
        ],
        schema=PRODUCTS_FIXTURE_SCHEMA,
    )


def raw_orders(spark):
    return spark.createDataFrame(
        [
            # happy path
            (1, "O-1", "21/8/2016", "25/8/2016", "Standard Class", "C1", "FUR-CH-1",
             573.17, 7, 0.3, 63.689),
            # profit must be rounded to 2 dp: -14.926 -> -14.93
            (2, "O-1", "23/9/2017", "29/9/2017", "First Class", "C2", "TEC-AC-1",
             17.0, 4, 0.7, -14.926),
            # unknown customer -> referential quarantine
            (3, "O-2", "6/10/2016", "7/10/2016", "Same Day", "UNKNOWN", "FUR-CH-1",
             15.55, 3, 0.2, 5.64),
            # discount out of range -> constraint quarantine
            (4, "O-2", "3/10/2014", "3/10/2014", "Second Class", "C1", "TEC-AC-1",
             142.49, 3, 1.5, -3.0),
            # zero quantity -> constraint quarantine
            (5, "O-3", "3/10/2015", "5/10/2015", "Standard Class", "C1", "TEC-AC-1",
             142.49, 0, 0.2, 30.0),
            # unparseable date -> order_date NULL -> quarantine
            (6, "O-3", "not-a-date", "5/10/2015", "Standard Class", "C1", "TEC-AC-1",
             142.49, 2, 0.2, 10.0),
        ],
        schema=ORDERS_FIXTURE_SCHEMA,
    )


# ---------------------------------------------------------------------------
# Customers
# ---------------------------------------------------------------------------


def test_dim_customers_cleanses_whitespace(spark):
    result = build_dim_customers(raw_customers(spark))
    names = {r["customer_id"]: r["customer_name"] for r in result["valid"].collect()}
    assert names["C2"] == "Ad. ..am Hart"  # collapsed whitespace, trimmed
    assert names["C1"] == "Pierre Wener"


def test_dim_customers_quarantines_null_keys(spark):
    result = build_dim_customers(raw_customers(spark))
    assert result["valid"].count() == 2
    assert result["quarantined"].count() == 2
    violations = [set(r[VIOLATION_COL]) for r in result["quarantined"].collect()]
    assert {"customer_id_not_null"} in violations
    assert {"customer_name_not_null"} in violations


# ---------------------------------------------------------------------------
# Products
# ---------------------------------------------------------------------------


def test_dim_products_casts_price_and_cleanses(spark):
    result = build_dim_products(raw_products(spark))
    rows = {r["product_id"]: r for r in result["valid"].collect()}
    assert rows["FUR-CH-1"]["unit_price"] == 81.882  # string "81.882" -> double
    assert rows["TEC-AC-1"]["sub_category"] == "Accessories"


def test_dim_products_quarantines_bad_prices(spark):
    result = build_dim_products(raw_products(spark))
    assert result["valid"].count() == 2
    # A NULL unit_price violates both rules (>= 0 is unknown for NULL),
    # so it is tagged with both violation names.
    violations = [set(r[VIOLATION_COL]) for r in result["quarantined"].collect()]
    assert {"unit_price_non_negative"} in violations
    assert {"unit_price_non_negative", "unit_price_not_null"} in violations


# ---------------------------------------------------------------------------
# Fact orders (enrichment + task-3 requirements)
# ---------------------------------------------------------------------------


def _valid_fact(spark):
    customers = build_dim_customers(raw_customers(spark))["valid"]
    products = build_dim_products(raw_products(spark))["valid"]
    return build_fact_orders(raw_orders(spark), customers, products)


def test_fact_enriches_customer_and_product_attributes(spark):
    result = _valid_fact(spark)
    fact = result["valid"]
    rows = {r["row_id"]: r for r in fact.collect()}

    assert rows[1]["customer_name"] == "Pierre Wener"
    assert rows[1]["country"] == "United States"
    assert rows[1]["category"] == "Furniture"
    assert rows[1]["sub_category"] == "Chairs"
    assert rows[2]["category"] == "Technology"


def test_fact_rounds_profit_to_2dp(spark):
    rows = {r["row_id"]: r for r in _valid_fact(spark)["valid"].collect()}
    assert rows[1]["profit"] == 63.69      # 63.689 -> 63.69
    assert rows[2]["profit"] == -14.93     # -14.926 -> -14.93


def test_fact_parses_dates_and_derives_year(spark):
    rows = {r["row_id"]: r for r in _valid_fact(spark)["valid"].collect()}
    assert str(rows[1]["order_date"]) == "2016-08-21"  # dd/M/yyyy parsing
    assert rows[1]["order_year"] == 2016
    assert str(rows[2]["order_date"]) == "2017-09-23"
    assert rows[2]["order_year"] == 2017


def test_fact_quarantines_referential_and_constraint_violations(spark):
    result = _valid_fact(spark)
    assert result["valid"].count() == 2
    quarantined = result["quarantined"]
    violations = {r["row_id"]: set(r[VIOLATION_COL]) for r in quarantined.collect()}

    assert violations[3] == {"customer_matched"}          # unknown customer
    assert "discount_in_range" in violations[4]           # discount 1.5
    assert "quantity_positive" in violations[5]           # quantity 0
    assert "order_date_not_null" in violations[6]         # bad date
    assert result["stats"]["valid_rows"] == 2
    assert result["stats"]["quarantined_rows"] == 4


def test_fact_output_schema_is_exact(spark):
    expected = [
        "row_id", "order_id", "order_date", "ship_date", "ship_mode",
        "customer_id", "customer_name", "country", "product_id", "product_name",
        "category", "sub_category", "price", "quantity", "discount", "profit", "order_year",
    ]
    assert _valid_fact(spark)["valid"].columns == expected
