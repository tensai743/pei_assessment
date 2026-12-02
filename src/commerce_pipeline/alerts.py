"""Run monitoring + email alerting hooks.

Two alerting mechanisms:

1. **Job-level email notifications** - the scheduled Lakeflow Job is
   configured with ``emailNotifications.onFailure`` so any pipeline failure
   emails the on-call list (see README / job setup).
2. **Data-quality alert** - every run appends a row to
   ``pei.monitoring.pipeline_runs`` with valid/quarantined row counts. A
   Databricks SQL Alert on that table emails subscribers whenever a run
   quarantines rows or finishes with status FAILED, so silent data-quality
   degradation is caught even when the job itself succeeds.
"""

from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from commerce_pipeline.config import MONITORING_TABLE

MONITORING_SCHEMA = T.StructType(
    [
        T.StructField("run_id", T.StringType(), False),
        T.StructField("status", T.StringType(), False),
        T.StructField("dataset", T.StringType(), False),
        T.StructField("valid_rows", T.LongType(), False),
        T.StructField("quarantined_rows", T.LongType(), False),
        T.StructField("rules_evaluated", T.StringType(), True),
        T.StructField("run_ts", T.TimestampType(), False),
    ]
)


def record_run(spark: SparkSession, run_id: str, status: str, silver_stats: dict) -> dict:
    """Append one monitoring row per dataset to the pipeline_runs table."""
    run_ts = datetime.now(timezone.utc)
    rows = []
    for dataset, stats in silver_stats.items():
        rows.append(
            (
                run_id,
                status,
                dataset,
                int(stats.get("valid_rows", 0)),
                int(stats.get("quarantined_rows", 0)),
                ",".join(stats.get("rules", [])),
                run_ts,
            )
        )
    if not rows:
        rows = [(run_id, status, "pipeline", 0, 0, "", run_ts)]

    df = spark.createDataFrame(rows, schema=MONITORING_SCHEMA)
    df.write.mode("append").saveAsTable(MONITORING_TABLE)
    return {r[2]: {"valid": r[3], "quarantined": r[4]} for r in df.collect()}
