"""Run S3 model training, artifact verification, and MySQL comparison readback."""

from __future__ import annotations

import argparse
import json
import math
import os
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from credit_default.cleaning import CLEANING_FLAG_COLUMNS
from credit_default.config import AppConfig, load_config, mysql_environ
from credit_default.model_artifacts import (
    MODEL_COMPARISON_SCHEMA,
    MODEL_COMPARISON_TABLE,
    build_model_metadata,
    comparison_records,
    verify_reloaded_pipeline,
    write_model_artifacts,
)
from credit_default.model_builder import ModelComparisonResult, train_and_compare
from credit_default.mysql_io import read_table, write_dataframe
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_COLUMNS
from credit_default.splitting import SPLIT_COLUMN, SplitFrames

VALID_SPLIT_VALUES = ("train", "validation", "test")
_FLOAT_READBACK_COLUMNS = (
    "decision_threshold",
    "auc",
    "ks",
    "accuracy",
    "precision",
    "recall",
    "f1",
)
_INTEGER_READBACK_COLUMNS = ("tp", "fp", "tn", "fn")


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/local.yaml")
    return parser.parse_args()


def load_cleaned_splits(spark: SparkSession, cleaned_path: str) -> SplitFrames:
    """Load only persisted S2 cleaned data and validate its fixed split contract."""
    persisted = spark.read.parquet(cleaned_path)
    required_columns = [*RAW_COLUMNS, *CLEANING_FLAG_COLUMNS, SPLIT_COLUMN]
    missing_columns = [
        column for column in required_columns if column not in persisted.columns
    ]
    if missing_columns:
        raise ValueError(
            "persisted cleaned data is missing required columns: "
            + ", ".join(missing_columns)
        )

    invalid_split = F.col(SPLIT_COLUMN).isNull() | ~F.col(SPLIT_COLUMN).cast(
        "string"
    ).isin(*VALID_SPLIT_VALUES)
    if persisted.filter(invalid_split).limit(1).count() > 0:
        raise ValueError(
            f"{SPLIT_COLUMN} must contain only train, validation, or test"
        )

    if persisted.filter(F.col(ID_COLUMN).isNull()).limit(1).count() > 0:
        raise ValueError(f"{ID_COLUMN} must not be null in persisted cleaned data")

    duplicate_id_count = (
        persisted.groupBy(ID_COLUMN)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    if duplicate_id_count > 0:
        raise ValueError(f"{ID_COLUMN} must be unique across persisted cleaned data")

    partition_counts = {split_name: 0 for split_name in VALID_SPLIT_VALUES}
    for row in persisted.groupBy(SPLIT_COLUMN).count().collect():
        partition_counts[str(row[SPLIT_COLUMN])] = int(row["count"])
    empty_partitions = [
        split_name
        for split_name in VALID_SPLIT_VALUES
        if partition_counts[split_name] == 0
    ]
    if empty_partitions:
        raise ValueError(
            "persisted cleaned split partition is empty: "
            + ", ".join(empty_partitions)
        )

    return SplitFrames(
        train=persisted.filter(F.col(SPLIT_COLUMN) == F.lit("train")),
        validation=persisted.filter(F.col(SPLIT_COLUMN) == F.lit("validation")),
        test=persisted.filter(F.col(SPLIT_COLUMN) == F.lit("test")),
    )


def _validate_mysql_readback(
    readback: DataFrame, result: ModelComparisonResult
) -> int:
    readback_count = int(readback.count())
    if readback_count != 5:
        raise RuntimeError(
            f"MySQL {MODEL_COMPARISON_TABLE} readback count mismatch: "
            f"{readback_count} != 5"
        )

    expected_row = result.test_metrics.to_dict()
    expected_float_values = {
        "decision_threshold": expected_row["threshold"],
        **{column: expected_row[column] for column in _FLOAT_READBACK_COLUMNS[1:]},
    }
    best_test_rows = readback.filter(
        (F.col("model_name") == F.lit(result.best_name))
        & (F.col("evaluation_split") == F.lit("test"))
    ).collect()
    if len(best_test_rows) != 1:
        raise RuntimeError(
            "MySQL readback must contain exactly one best-model test row; "
            f"found {len(best_test_rows)}"
        )

    best_test = best_test_rows[0]
    if int(best_test["is_best"]) != 1:
        raise RuntimeError("MySQL best-model test row must have is_best=1")

    for column, expected_value in expected_float_values.items():
        actual_value = float(best_test[column])
        if not math.isfinite(actual_value) or not math.isclose(
            actual_value,
            float(expected_value),
            rel_tol=0.0,
            abs_tol=1e-12,
        ):
            raise RuntimeError(
                f"MySQL readback {column} mismatch for best-model test row: "
                f"{actual_value} != {expected_value}"
            )

    for column in _INTEGER_READBACK_COLUMNS:
        actual_value = int(best_test[column])
        expected_value = int(expected_row[column])
        if actual_value != expected_value:
            raise RuntimeError(
                f"MySQL readback {column} mismatch for best-model test row: "
                f"{actual_value} != {expected_value}"
            )

    return readback_count


def run_training(
    spark: SparkSession,
    config: AppConfig,
    *,
    output_dir: Path | None = None,
    summary_path: Path = Path("reports/s3/model_summary.json"),
) -> dict[str, object]:
    """Train, select on validation, test once, persist artifacts, and verify MySQL."""
    splits = load_cleaned_splits(spark, config.cleaned_data_path)
    train_count = int(splits.train.count())
    validation_count = int(splits.validation.count())
    test_count = int(splits.test.count())
    positive_count = int(
        splits.train.filter(F.col(LABEL_COLUMN) == F.lit(1)).count()
    )
    positive_rate = positive_count / train_count

    result = train_and_compare(
        splits.train,
        splits.validation,
        splits.test,
        config.model,
    )
    trained_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    metadata = build_model_metadata(
        result,
        config=config,
        spark_version=spark.version,
        trained_at=trained_at,
        train_count=train_count,
        validation_count=validation_count,
        test_count=test_count,
        positive_rate=positive_rate,
    )
    artifact_dir = Path(output_dir) if output_dir is not None else config.model.output_dir
    artifacts = write_model_artifacts(result.best_pipeline, metadata, artifact_dir)
    reload_verification = verify_reloaded_pipeline(
        result.best_pipeline,
        artifact_dir,
        splits.test,
        decision_threshold=float(metadata["decision_threshold"]),
    )

    records = comparison_records(
        result,
        config=config,
        spark_version=spark.version,
        trained_at=trained_at,
    )
    comparison_df = spark.createDataFrame(records, schema=MODEL_COMPARISON_SCHEMA)
    write_dataframe(
        comparison_df,
        MODEL_COMPARISON_TABLE,
        "overwrite",
        config.mysql,
    )
    readback = read_table(spark, MODEL_COMPARISON_TABLE, config.mysql)
    mysql_readback_count = _validate_mysql_readback(readback, result)

    summary_file = Path(summary_path)
    summary: dict[str, object] = {
        "model_version": metadata["model_version"],
        "best_model_name": result.best_name,
        "model_type": metadata["model_type"],
        "imbalance_strategy": metadata["imbalance_strategy"],
        "decision_threshold": metadata["decision_threshold"],
        "train_count": train_count,
        "validation_count": validation_count,
        "test_count": test_count,
        "positive_rate": positive_rate,
        "candidate_validation": metadata["candidate_validation"],
        "validation_metrics": metadata["validation_metrics"],
        "test_metrics": metadata["test_metrics"],
        "reload_verification": reload_verification,
        "mysql_readback_count": mysql_readback_count,
        "model_dir": artifacts["model_dir"],
        "metadata_path": artifacts["metadata_path"],
        "summary_path": str(summary_file),
        "spark_version": spark.version,
        "trained_at": trained_at,
    }
    summary_file.parent.mkdir(parents=True, exist_ok=True)
    summary_file.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return summary


def main() -> None:
    args = _parse_args()
    config = load_config(
        config_path=args.config,
        environ=mysql_environ(os.environ),
    )
    spark = (
        SparkSession.builder.appName("s3-model-training")
        .master(config.spark_master)
        .getOrCreate()
    )
    try:
        summary = run_training(spark, config)
        print("S3 training completed")
        print(json.dumps(summary, ensure_ascii=False, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
