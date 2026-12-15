"""Model artifact persistence, metadata, reload checks, and comparison rows."""

from __future__ import annotations

import json
import math
import shutil
from dataclasses import asdict
from pathlib import Path
from typing import Mapping

from pyspark.ml.functions import vector_to_array
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StructField, StructType, StringType

from credit_default.config import AppConfig
from credit_default.evaluation import BinaryMetrics, PROBABILITY_COLUMN
from credit_default.features import MODEL_FEATURE_COLUMNS
from credit_default.model_builder import CandidateResult, ModelComparisonResult
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN

PIPELINE_DIRNAME = "pipeline_model"
METADATA_FILENAME = "metadata.json"
MODEL_COMPARISON_TABLE = "model_comparison"

REQUIRED_METADATA_KEYS = frozenset(
    {
        "model_version",
        "model_name",
        "model_type",
        "imbalance_strategy",
        "feature_columns",
        "label_column",
        "decision_threshold",
        "utilization_cap",
        "debt_ratio_cap",
        "spark_version",
        "trained_at",
        "train_count",
        "validation_count",
        "test_count",
        "positive_rate",
        "training_config",
        "validation_metrics",
        "test_metrics",
        "candidate_validation",
    }
)

MODEL_COMPARISON_COLUMNS = (
    "model_version",
    "model_name",
    "evaluation_split",
    "model_type",
    "imbalance_strategy",
    "decision_threshold",
    "auc",
    "ks",
    "accuracy",
    "precision",
    "recall",
    "f1",
    "tp",
    "fp",
    "tn",
    "fn",
    "is_best",
    "spark_version",
    "trained_at",
)

MODEL_COMPARISON_SCHEMA = StructType(
    [
        StructField("model_version", StringType(), False),
        StructField("model_name", StringType(), False),
        StructField("evaluation_split", StringType(), False),
        StructField("model_type", StringType(), False),
        StructField("imbalance_strategy", StringType(), False),
        StructField("decision_threshold", DoubleType(), False),
        StructField("auc", DoubleType(), False),
        StructField("ks", DoubleType(), False),
        StructField("accuracy", DoubleType(), False),
        StructField("precision", DoubleType(), False),
        StructField("recall", DoubleType(), False),
        StructField("f1", DoubleType(), False),
        StructField("tp", LongType(), False),
        StructField("fp", LongType(), False),
        StructField("tn", LongType(), False),
        StructField("fn", LongType(), False),
        StructField("is_best", IntegerType(), False),
        StructField("spark_version", StringType(), False),
        StructField("trained_at", StringType(), False),
    ]
)


def _best_candidate(result: ModelComparisonResult) -> CandidateResult:
    for candidate in result.candidates:
        if candidate.name == result.best_name:
            return candidate
    raise ValueError(f"best_name {result.best_name!r} is not among candidates")


def _safe_training_config(config: AppConfig) -> dict[str, object]:
    model_config = asdict(config.model)
    model_config["output_dir"] = str(config.model.output_dir)
    return {
        "app_env": config.app_env,
        "spark_master": config.spark_master,
        "split": asdict(config.split),
        "model": model_config,
    }


def build_model_metadata(
    result: ModelComparisonResult,
    *,
    config: AppConfig,
    spark_version: str,
    trained_at: str,
    train_count: int,
    validation_count: int,
    test_count: int,
    positive_rate: float,
) -> dict[str, object]:
    """Build complete, secret-free metadata for the selected model."""
    best = _best_candidate(result)
    return {
        "model_version": config.model.model_version,
        "model_name": result.best_name,
        "model_type": best.model_type,
        "imbalance_strategy": best.imbalance_strategy,
        "feature_columns": list(MODEL_FEATURE_COLUMNS),
        "label_column": LABEL_COLUMN,
        "decision_threshold": float(result.test_metrics.threshold),
        "utilization_cap": float(config.model.utilization_cap),
        "debt_ratio_cap": float(config.model.debt_ratio_cap),
        "spark_version": spark_version,
        "trained_at": trained_at,
        "train_count": int(train_count),
        "validation_count": int(validation_count),
        "test_count": int(test_count),
        "positive_rate": float(positive_rate),
        "training_config": _safe_training_config(config),
        "validation_metrics": best.validation_metrics.to_dict(),
        "test_metrics": result.test_metrics.to_dict(),
        "candidate_validation": {
            candidate.name: candidate.validation_metrics.to_dict()
            for candidate in result.candidates
        },
    }


def _validate_metadata(metadata: Mapping[str, object]) -> None:
    missing = sorted(REQUIRED_METADATA_KEYS - set(metadata))
    if missing:
        raise ValueError(
            "metadata is missing required keys: " + ", ".join(missing)
        )

    feature_columns = metadata["feature_columns"]
    if not isinstance(feature_columns, (list, tuple)):
        raise ValueError("metadata feature_columns must be a sequence")
    for leaked_column in (ID_COLUMN, LABEL_COLUMN):
        if leaked_column in feature_columns:
            raise ValueError(
                f"metadata feature_columns must not contain leaked column: {leaked_column}"
            )


def write_model_artifacts(
    pipeline: PipelineModel,
    metadata: Mapping[str, object],
    output_dir: Path,
) -> dict[str, str]:
    """Save a complete pipeline and stable JSON metadata under output_dir."""
    _validate_metadata(metadata)
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)

    pipeline_dir = destination / PIPELINE_DIRNAME
    if pipeline_dir.is_symlink() or pipeline_dir.is_file():
        pipeline_dir.unlink()
    elif pipeline_dir.exists():
        shutil.rmtree(pipeline_dir)
    pipeline.write().overwrite().save(pipeline_dir.resolve().as_uri())

    metadata_path = destination / METADATA_FILENAME
    serialized = json.dumps(
        dict(metadata),
        ensure_ascii=False,
        indent=2,
        sort_keys=True,
    )
    metadata_path.write_text(serialized + "\n", encoding="utf-8")
    return {
        "model_dir": str(pipeline_dir),
        "metadata_path": str(metadata_path),
    }


def _prediction_frame(pipeline: PipelineModel, evaluation_df: DataFrame, threshold: float) -> DataFrame:
    predictions = pipeline.transform(evaluation_df)
    required = {ID_COLUMN, PROBABILITY_COLUMN, "prediction"}
    missing = sorted(required - set(predictions.columns))
    if missing:
        raise ValueError(
            "prediction DataFrame is missing required columns: " + ", ".join(missing)
        )

    positive_probability = vector_to_array(F.col(PROBABILITY_COLUMN))[1]
    return predictions.select(
        F.col(ID_COLUMN),
        positive_probability.cast("double").alias("_probability"),
        F.col("prediction").cast("int").alias("_default_prediction"),
        F.when(positive_probability >= F.lit(float(threshold)), 1)
        .otherwise(0)
        .cast("int")
        .alias("_threshold_prediction"),
    )


def verify_reloaded_pipeline(
    pipeline: PipelineModel,
    output_dir: Path,
    evaluation_df: DataFrame,
    *,
    decision_threshold: float,
    probability_tolerance: float = 1e-6,
) -> dict[str, object]:
    """Reload a saved pipeline and verify exact agreement with the original."""
    threshold = float(decision_threshold)
    tolerance = float(probability_tolerance)
    if not math.isfinite(threshold):
        raise ValueError("decision_threshold must be finite")
    if not math.isfinite(tolerance) or tolerance < 0:
        raise ValueError("probability_tolerance must be finite and non-negative")
    if ID_COLUMN not in evaluation_df.columns:
        raise ValueError(f"evaluation DataFrame is missing required column: {ID_COLUMN}")

    reloaded = PipelineModel.load((Path(output_dir) / PIPELINE_DIRNAME).resolve().as_uri())
    original_predictions = _prediction_frame(pipeline, evaluation_df, threshold)
    reloaded_predictions = _prediction_frame(reloaded, evaluation_df, threshold)

    original_count = original_predictions.count()
    reloaded_count = reloaded_predictions.count()
    if original_count != reloaded_count:
        raise RuntimeError(
            "reloaded pipeline prediction count mismatch: "
            f"{reloaded_count} != {original_count}"
        )
    if original_count == 0:
        raise RuntimeError("evaluation DataFrame must not be empty")

    null_ids = original_predictions.filter(F.col(ID_COLUMN).isNull()).limit(1).count()
    if null_ids > 0:
        raise RuntimeError(f"{ID_COLUMN} must not be null when verifying reloaded predictions")
    distinct_ids = original_predictions.select(ID_COLUMN).distinct().count()
    if distinct_ids != original_count:
        raise RuntimeError(f"{ID_COLUMN} must be unique when verifying reloaded predictions")

    original = original_predictions.alias("original")
    reloaded_alias = reloaded_predictions.alias("reloaded")
    joined = original.join(
        reloaded_alias,
        on=ID_COLUMN,
        how="inner",
    )
    compared_count = joined.count()
    if compared_count != original_count:
        raise RuntimeError(
            "reloaded pipeline row_id join count mismatch: "
            f"{compared_count} != {original_count}"
        )

    probability_diff = F.abs(
        F.col("original._probability") - F.col("reloaded._probability")
    )
    invalid_probability_diff = probability_diff.isNull() | F.isnan(probability_diff)
    default_mismatch = F.col("original._default_prediction") != F.col(
        "reloaded._default_prediction"
    )
    threshold_mismatch = F.col("original._threshold_prediction") != F.col(
        "reloaded._threshold_prediction"
    )
    stats = joined.agg(
        F.sum(invalid_probability_diff.cast("int")).alias("invalid_probability_count"),
        F.coalesce(F.max(probability_diff), F.lit(0.0)).alias("max_probability_diff"),
        F.sum(default_mismatch.cast("int")).alias("default_prediction_mismatches"),
        F.sum(threshold_mismatch.cast("int")).alias("threshold_prediction_mismatches"),
    ).first()

    invalid_probability_count = int(stats["invalid_probability_count"] or 0)
    max_probability_diff = float(stats["max_probability_diff"] or 0.0)
    default_prediction_mismatches = int(stats["default_prediction_mismatches"] or 0)
    threshold_prediction_mismatches = int(stats["threshold_prediction_mismatches"] or 0)

    if invalid_probability_count > 0 or not math.isfinite(max_probability_diff):
        raise RuntimeError("reloaded pipeline produced invalid probability values")
    if max_probability_diff > tolerance:
        raise RuntimeError(
            "reloaded pipeline probability mismatch: "
            f"max={max_probability_diff} > tolerance={tolerance}"
        )
    if default_prediction_mismatches > 0:
        raise RuntimeError(
            "reloaded pipeline default prediction mismatches: "
            f"{default_prediction_mismatches}"
        )
    if threshold_prediction_mismatches > 0:
        raise RuntimeError(
            "reloaded pipeline threshold prediction mismatches: "
            f"{threshold_prediction_mismatches}"
        )

    return {
        "compared_count": compared_count,
        "max_probability_diff": max_probability_diff,
        "default_prediction_mismatches": default_prediction_mismatches,
        "threshold_prediction_mismatches": threshold_prediction_mismatches,
    }


def _comparison_row(
    *,
    model_version: str,
    model_name: str,
    evaluation_split: str,
    model_type: str,
    imbalance_strategy: str,
    metrics: BinaryMetrics,
    is_best: int,
    spark_version: str,
    trained_at: str,
) -> dict[str, object]:
    metric_values = metrics.to_dict()
    return {
        "model_version": model_version,
        "model_name": model_name,
        "evaluation_split": evaluation_split,
        "model_type": model_type,
        "imbalance_strategy": imbalance_strategy,
        "decision_threshold": float(metric_values["threshold"]),
        "auc": float(metric_values["auc"]),
        "ks": float(metric_values["ks"]),
        "accuracy": float(metric_values["accuracy"]),
        "precision": float(metric_values["precision"]),
        "recall": float(metric_values["recall"]),
        "f1": float(metric_values["f1"]),
        "tp": int(metric_values["tp"]),
        "fp": int(metric_values["fp"]),
        "tn": int(metric_values["tn"]),
        "fn": int(metric_values["fn"]),
        "is_best": int(is_best),
        "spark_version": spark_version,
        "trained_at": trained_at,
    }


def comparison_records(
    result: ModelComparisonResult,
    *,
    config: AppConfig,
    spark_version: str,
    trained_at: str,
) -> list[dict[str, object]]:
    """Return four validation rows plus one selected-model test row."""
    records = [
        _comparison_row(
            model_version=config.model.model_version,
            model_name=candidate.name,
            evaluation_split="validation",
            model_type=candidate.model_type,
            imbalance_strategy=candidate.imbalance_strategy,
            metrics=candidate.validation_metrics,
            is_best=int(candidate.name == result.best_name),
            spark_version=spark_version,
            trained_at=trained_at,
        )
        for candidate in result.candidates
    ]
    best = _best_candidate(result)
    records.append(
        _comparison_row(
            model_version=config.model.model_version,
            model_name=best.name,
            evaluation_split="test",
            model_type=best.model_type,
            imbalance_strategy=best.imbalance_strategy,
            metrics=result.test_metrics,
            is_best=1,
            spark_version=spark_version,
            trained_at=trained_at,
        )
    )
    return records
