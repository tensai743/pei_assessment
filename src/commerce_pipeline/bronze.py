"""Bronze layer: land each source file as a raw Delta table, as-is.

Bronze does no cleansing and drops nothing; the only normalisation applied is
column-name sanitisation (Delta cannot store names with spaces such as
'Customer ID'), so ``Customer ID`` lands as ``customer_id``. Each raw table
carries ingestion metadata (_source_file, _ingested_at) for traceability.
"""

import re

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from commerce_pipeline.config import BRONZE_TABLES, SOURCE_FILES


def sanitize_column_name(name: str) -> str:
    """'Customer ID' -> 'customer_id', 'Sub-Category' -> 'sub_category'."""
    return re.sub(r"[^0-9a-zA-Z]+", "_", name.strip()).strip("_").lower()


def sanitize_column_names(df: DataFrame) -> DataFrame:
    return df.toDF(*[sanitize_column_name(c) for c in df.columns])


def add_ingestion_metadata(df: DataFrame, source_name: str) -> DataFrame:
    return (
        df.withColumn("_source_file", F.lit(SOURCE_FILES[source_name]["path"]))
        .withColumn("_ingested_at", F.current_timestamp())
    )


def read_excel(spark: SparkSession, path: str, options: dict) -> DataFrame:
    """Read an Excel file, preferring the native reader with a read_files fallback."""
    try:
        reader = spark.read.format("excel")
        for key, value in options.items():
            reader = reader.option(key, value)
        return reader.load(path)
    except Exception:
        opts = ", ".join(f"{k} => '{v}'" for k, v in options.items())
        return spark.sql(
            f"SELECT * FROM read_files('{path}', format => 'excel', {opts}, "
            "schemaEvolutionMode => 'none')"
        )

def read_source(spark: SparkSession, source_name: str) -> DataFrame:
    cfg = SOURCE_FILES[source_name]
    fmt = cfg["format"]
    if fmt == "excel":
        df = read_excel(spark, cfg["path"], cfg["options"])
    else:
        reader = spark.read.format(fmt)
        for key, value in cfg["options"].items():
            reader = reader.option(key, value)
        df = reader.load(cfg["path"])
    if len(df.columns) == 0:
        raise ValueError(f"Source '{source_name}' at {cfg['path']} read as empty schema")
    return add_ingestion_metadata(sanitize_column_names(df), source_name)

def run_bronze(spark: SparkSession) -> dict:
    """Read all sources and persist them as bronze Delta tables."""
    bronze_dfs = {}
    for source_name, table in BRONZE_TABLES.items():
        df = read_source(spark, source_name)
        (
            df.write.mode("overwrite")
            .option("overwriteSchema", "true")
            .saveAsTable(table)
        )
        bronze_dfs[source_name] = spark.table(table)
    return bronze_dfs
