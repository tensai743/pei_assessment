"""Reusable data-quality framework.

Two layers of protection used by the silver layer:

1. ``enforce_schema``  - schema enforcement: selects exactly the expected
   columns, casts them with ``try_cast`` so bad values become NULL (which the
   rule engine then quarantines) instead of blowing up the job.
2. ``apply_rules``     - declarative data rules (not-null, ranges, FK matches,
   ...). Rows violating any rule are split out into a quarantine DataFrame
   tagged with the failing rule names - nothing is silently dropped.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

VIOLATION_COL = "_quality_violations"


class SchemaError(Exception):
    """Raised when an incoming dataset is missing required columns."""


def enforce_schema(df: DataFrame, schema: StructType, passthrough: tuple = ()) -> DataFrame:
    """Enforce an explicit schema on *df*.

    - Fails fast if an expected column is entirely missing (structural drift).
    - Casts each column to the declared type with try_cast; values that cannot
      be cast become NULL and are caught downstream by not-null rules.
    - ``passthrough`` names optional context columns (e.g. _rescued_data,
      _source_file, _ingested_at) that ride along when present, so
      quarantined rows keep their bronze lineage context without being part
      of the data contract.
    """
    missing = [f.name for f in schema.fields if f.name not in df.columns]
    if missing:
        raise SchemaError(f"Missing expected column(s): {missing}")
    declared = {f.name for f in schema.fields}
    selects = [
        F.expr(f"try_cast(`{f.name}` AS {f.dataType.simpleString()}) AS `{f.name}`")
        for f in schema.fields
    ]
    selects += [F.col(c) for c in passthrough if c in df.columns and c not in declared]
    return df.select(*selects)


def apply_rules(df: DataFrame, rules: list) -> tuple:
    """Split *df* into (valid_df, quarantined_df, stats).

    Each rule is a dict: {"name": str, "expression": str} where the expression
    is a boolean SQL expression that must hold TRUE for a row to be valid.
    NULL expressions are treated as violations (so try_cast failures, which
    produce NULLs, are quarantined too).

    The quarantine DataFrame carries ``_quality_violations``, an array of the
    names of every rule the row failed, plus one boolean flag per rule.
    """
    if not rules:
        return df.drop(VIOLATION_COL), df.withColumn(VIOLATION_COL, F.array()).limit(0), {
            "valid_rows": 0,
            "quarantined_rows": 0,
        }

    flags = []
    for rule in rules:
        expr = F.expr(rule["expression"])
        flags.append(F.when(expr.isNull() | ~expr, F.lit(rule["name"]))
                     .otherwise(None))
        df = df.withColumn(
            f"_check_{rule['name']}", F.coalesce(expr, F.lit(False))
        )

    df = df.withColumn(VIOLATION_COL, F.filter(F.array(*flags), lambda x: x.isNotNull()))

    valid = df.where(F.size(VIOLATION_COL) == 0).drop(VIOLATION_COL, *[f"_check_{r['name']}" for r in rules])
    quarantined = df.where(F.size(VIOLATION_COL) > 0)

    n_valid = valid.count()
    n_bad = quarantined.count()
    stats = {"valid_rows": n_valid, "quarantined_rows": n_bad, "rules": [r["name"] for r in rules]}
    return valid, quarantined, stats


def quarantine_stats(quarantined: DataFrame) -> dict:
    """Per-rule violation counts for a quarantine DataFrame."""
    if quarantined.rdd.isEmpty():
        return {}
    rows = quarantined.select(F.explode(VIOLATION_COL).alias("rule")).groupBy("rule").count().collect()
    return {r["rule"]: r["count"] for r in rows}
