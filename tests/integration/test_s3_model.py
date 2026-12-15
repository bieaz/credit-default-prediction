from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from credit_default.config import PROJECT_ROOT, load_config
from credit_default.model_artifacts import METADATA_FILENAME, PIPELINE_DIRNAME
from credit_default.mysql_io import read_table
from jobs import train_model

JDBC_JAR = PROJECT_ROOT / "lib" / "jdbc" / "mysql-connector-j-8.4.0.jar"


@pytest.fixture(scope="module")
def jdbc_spark() -> SparkSession:
    if not JDBC_JAR.is_file():
        pytest.fail(f"JDBC driver missing: {JDBC_JAR}")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    session = (
        SparkSession.builder.master("local[2]")
        .appName("credit-default-s3-model-integration")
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
    reason="set RUN_MYSQL_INTEGRATION=1 after S3 model training setup",
)
def test_s3_real_model_training_artifacts_and_mysql_readback(
    jdbc_spark: SparkSession, tmp_path: Path
) -> None:
    config = load_config(config_path=PROJECT_ROOT / "configs" / "local.yaml")
    output_dir = tmp_path / "model"
    summary_path = tmp_path / "model_summary.json"

    summary = train_model.run_training(
        jdbc_spark,
        config,
        output_dir=output_dir,
        summary_path=summary_path,
    )

    assert (output_dir / PIPELINE_DIRNAME).is_dir()
    assert (output_dir / METADATA_FILENAME).is_file()
    assert summary_path.is_file()
    assert summary["reload_verification"]["compared_count"] == summary["test_count"]
    assert summary["reload_verification"]["max_probability_diff"] <= 1e-6
    assert summary["reload_verification"]["default_prediction_mismatches"] == 0
    assert summary["reload_verification"]["threshold_prediction_mismatches"] == 0

    readback = read_table(jdbc_spark, "model_comparison", config.mysql)
    assert readback.count() == 5
    best_test_rows = readback.filter(
        (readback["model_name"] == summary["best_model_name"])
        & (readback["evaluation_split"] == "test")
    ).collect()
    assert len(best_test_rows) == 1
    best_test = best_test_rows[0]
    expected_metrics = summary["test_metrics"]
    for column in ("auc", "ks", "recall", "f1"):
        assert abs(float(best_test[column]) - float(expected_metrics[column])) <= 1e-12
    assert abs(
        float(best_test["decision_threshold"]) - float(expected_metrics["threshold"])
    ) <= 1e-12

    serialized_summary = summary_path.read_text(encoding="utf-8")
    serialized_metadata = (output_dir / METADATA_FILENAME).read_text(encoding="utf-8")
    assert json.loads(serialized_summary)["mysql_readback_count"] == 5
    if config.mysql.password:
        assert config.mysql.password not in serialized_summary
        assert config.mysql.password not in serialized_metadata
