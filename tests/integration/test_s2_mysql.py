from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from credit_default.config import PROJECT_ROOT, load_config
from credit_default.eda import EDA_TABLE_NAMES, build_eda_tables
from credit_default.mysql_io import read_table

JDBC_JAR = PROJECT_ROOT / "lib" / "jdbc" / "mysql-connector-j-8.4.0.jar"


@pytest.fixture(scope="module")
def jdbc_spark() -> SparkSession:
    if not JDBC_JAR.is_file():
        pytest.fail(f"JDBC driver missing: {JDBC_JAR}")
    # Keep the Spark worker and driver on the pytest interpreter.  A bare
    # integration-test invocation otherwise lets Spark fall back to the
    # system Python, which can differ from the project's .venv Python.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("credit-default-s2-jdbc-integration")
        .config("spark.jars", str(JDBC_JAR))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )
    assert JDBC_JAR.name in session.sparkContext._jsc.sc().listJars().toString()
    yield session
    session.stop()


@pytest.mark.skipif(
    os.getenv("RUN_MYSQL_INTEGRATION") != "1",
    reason="set RUN_MYSQL_INTEGRATION=1 after the S2 batch run",
)
def test_mysql_tables_match_local_eda_counts(jdbc_spark: SparkSession) -> None:
    config = load_config(config_path=PROJECT_ROOT / "configs" / "local.yaml")
    persisted = jdbc_spark.read.parquet(config.cleaned_data_path).cache()
    try:
        local_tables = build_eda_tables(persisted)
        for logical_name, physical_name in EDA_TABLE_NAMES.items():
            local_count = int(local_tables[logical_name].count())
            readback_count = int(read_table(jdbc_spark, physical_name, config.mysql).count())
            assert readback_count == local_count, (
                f"{physical_name}: JDBC readback {readback_count} != local {local_count}"
            )
    finally:
        persisted.unpersist()
