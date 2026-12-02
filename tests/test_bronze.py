"""Unit tests for the bronze layer."""

from commerce_pipeline.bronze import sanitize_column_name, sanitize_column_names
from commerce_pipeline.config import (
    CHECKPOINT_DIRS,
    SCHEMA_LOCATION_DIRS,
    SOURCE_FILES,
    VOLUME_PATH,
)


def test_sanitize_column_name_normalises_source_headers():
    assert sanitize_column_name("Customer ID") == "customer_id"
    assert sanitize_column_name("Sub-Category") == "sub_category"
    assert sanitize_column_name("Price per product") == "price_per_product"
    assert sanitize_column_name("email") == "email"


def test_sanitize_column_names_renames_all_columns(spark):
    df = spark.createDataFrame([("a", 1)], ["Customer ID", "Order Date"])
    assert sanitize_column_names(df).columns == ["customer_id", "order_date"]


def test_all_sources_are_configured():
    """Every source points at the shared volume directory with its own file
    glob, so Auto Loader picks up new per-source files incrementally."""
    assert set(SOURCE_FILES.keys()) == {"orders", "products", "customers"}
    for name, cfg in SOURCE_FILES.items():
        assert cfg["path"] == VOLUME_PATH, f"{name} must read the volume dir"
        assert cfg["glob"], f"{name} missing pathGlobFilter glob"
        assert cfg["format"], f"{name} missing format"
        assert isinstance(cfg["options"], dict)


def test_autoloader_checkpoints_live_outside_the_source_volume():
    """Checkpoints and inferred schemas must sit outside the ingested
    directory (Auto Loader would otherwise ingest its own bookkeeping),
    and schema locations must not collide with checkpoint dirs."""
    assert set(CHECKPOINT_DIRS) == set(SOURCE_FILES)
    for name in SOURCE_FILES:
        checkpoint = CHECKPOINT_DIRS[name]
        assert not checkpoint.startswith(VOLUME_PATH + "/")
        assert SCHEMA_LOCATION_DIRS[name] != checkpoint
