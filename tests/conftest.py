"""Pytest fixtures shared by the whole suite.

The spark fixture reuses the active Databricks session when tests run on a
cluster, and falls back to a local SparkSession so the suite also runs on a
developer laptop (``pip install pyspark pytest`` then ``pytest``).
"""

import os
import sys

import pytest

# Make the src package importable no matter where pytest is invoked from.
SRC_PATH = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir, "src"))
if SRC_PATH not in sys.path:
    sys.path.insert(0, SRC_PATH)


@pytest.fixture(scope="session")
def spark():
    from pyspark.sql import SparkSession

    session = SparkSession.getActiveSession()
    if session is None:
        session = (
            SparkSession.builder.master("local[*]")
            .appName("commerce-sales-pipeline-tests")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
    else:
        session.conf.set("spark.sql.shuffle.partitions", "4")
    yield session
    if SparkSession.getActiveSession() is None:
        session.stop()
