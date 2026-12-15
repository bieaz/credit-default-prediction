"""Load a saved model pipeline and produce standardized S5 prediction messages."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

from pyspark.ml.functions import vector_to_array
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import DataFrame, functions as F

from credit_default.features import MODEL_FEATURE_COLUMNS
from credit_default.model_artifacts import (
    METADATA_FILENAME,
    PIPELINE_DIRNAME,
    REQUIRED_METADATA_KEYS,
)
from credit_default.replay import format_kafka_timestamp
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
)

_PROBABILITY_COLUMN = "probability"
_PROBABILITY_VALUES_COLUMN = "_prediction_probability_values"
_DEFAULT_PROBABILITY_COLUMN = "_prediction_probability_default"
_LOW_RISK_BOUNDARY = 0.20
_REQUIRED_INPUT_COLUMNS = (
    ID_COLUMN,
    "application_id",
    "event_time",
    "ingest_time",
    *FEATURE_COLUMNS,
)


@dataclass(frozen=True)
class LoadedPredictionModel:
    pipeline: PipelineModel
    model_version: str
    decision_threshold: float
    feature_columns: tuple[str, ...]


def _read_metadata(model_dir: str | Path) -> dict[str, object]:
    metadata_path = Path(model_dir) / METADATA_FILENAME
    try:
        metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ValueError(f"model metadata not found: {metadata_path}") from exc
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"model metadata is unreadable: {metadata_path}") from exc
    if not isinstance(metadata, dict):
        raise ValueError("model metadata must be a JSON object")
    missing = sorted(REQUIRED_METADATA_KEYS - set(metadata))
    if missing:
        raise ValueError(
            "model metadata is missing required keys: " + ", ".join(missing)
        )
    return metadata


def _validate_model_metadata(
    metadata: dict[str, object],
    expected_model_version: str | None,
) -> tuple[str, float, tuple[str, ...]]:
    model_version = metadata["model_version"]
    if (
        not isinstance(model_version, str)
        or not model_version
        or model_version != model_version.strip()
    ):
        raise ValueError("model metadata model_version must be a non-empty string")
    if expected_model_version is not None and model_version != expected_model_version:
        raise ValueError(
            "model metadata model_version does not match expected model_version"
        )

    raw_feature_columns = metadata["feature_columns"]
    if (
        not isinstance(raw_feature_columns, list)
        or not all(isinstance(column, str) for column in raw_feature_columns)
        or tuple(raw_feature_columns) != MODEL_FEATURE_COLUMNS
    ):
        raise ValueError(
            "model metadata feature_columns must match MODEL_FEATURE_COLUMNS exactly"
        )

    if metadata["label_column"] != LABEL_COLUMN:
        raise ValueError(
            f"model metadata label_column must be {LABEL_COLUMN}"
        )

    threshold_value = metadata["decision_threshold"]
    if isinstance(threshold_value, bool) or not isinstance(threshold_value, (int, float)):
        raise ValueError("model metadata decision_threshold must be a finite number")
    decision_threshold = float(threshold_value)
    if (
        not math.isfinite(decision_threshold)
        or not _LOW_RISK_BOUNDARY < decision_threshold <= 1.0
    ):
        raise ValueError(
            "model metadata decision_threshold must be in (0.20, 1.0]"
        )

    return model_version, decision_threshold, tuple(raw_feature_columns)


def load_prediction_model(
    model_dir: str | Path,
    expected_model_version: str | None = None,
) -> LoadedPredictionModel:
    """Load the complete saved pipeline and its already-fitted preprocessing."""
    metadata = _read_metadata(model_dir)
    model_version, decision_threshold, feature_columns = _validate_model_metadata(
        metadata,
        expected_model_version,
    )
    pipeline_uri = (Path(model_dir) / PIPELINE_DIRNAME).resolve().as_uri()
    pipeline = PipelineModel.load(pipeline_uri)
    return LoadedPredictionModel(
        pipeline=pipeline,
        model_version=model_version,
        decision_threshold=decision_threshold,
        feature_columns=feature_columns,
    )


def _validate_input_frame(input_df: DataFrame) -> None:
    missing = [column for column in _REQUIRED_INPUT_COLUMNS if column not in input_df.columns]
    if missing:
        raise ValueError(f"missing required input column: {missing[0]}")

    row_id = F.col(ID_COLUMN)
    invalid_row_id = row_id.isNull() | (F.trim(row_id.cast("string")) == "")
    if input_df.filter(invalid_row_id).limit(1).count() > 0:
        raise ValueError(f"{ID_COLUMN} must be non-null and non-blank")

    duplicate_row_id = (
        input_df.groupBy(ID_COLUMN)
        .count()
        .filter(F.col("count") > F.lit(1))
        .limit(1)
        .count()
    )
    if duplicate_row_id > 0:
        raise ValueError(f"{ID_COLUMN} must be unique within a prediction batch")


def predict_dataframe(
    input_df: DataFrame,
    model: LoadedPredictionModel,
    *,
    prediction_time: object,
) -> DataFrame:
    """Predict a micro-batch with the loaded pipeline and restore stream metadata."""
    prediction_time_text = format_kafka_timestamp(prediction_time)  # type: ignore[arg-type]
    _validate_input_frame(input_df)

    envelope = input_df.select(
        F.col(ID_COLUMN),
        F.col("application_id"),
        F.col("event_time"),
        F.col("ingest_time"),
    )

    prepared = input_df.withColumn(LABEL_COLUMN, F.lit(None).cast("int"))
    transformed = model.pipeline.transform(prepared)
    if _PROBABILITY_COLUMN not in transformed.columns:
        raise ValueError(f"model pipeline did not produce probability column: {_PROBABILITY_COLUMN}")

    if transformed.filter(F.col(_PROBABILITY_COLUMN).isNull()).limit(1).count() > 0:
        raise ValueError("probability must not be null")
    scored = transformed.withColumn(
        _PROBABILITY_VALUES_COLUMN,
        vector_to_array(F.col(_PROBABILITY_COLUMN)),
    )
    probability_values = F.col(_PROBABILITY_VALUES_COLUMN)
    probability = probability_values.getItem(1)
    invalid_probability = (
        probability_values.isNull()
        | (F.size(probability_values) != F.lit(2))
        | probability.isNull()
        | F.isnan(probability)
        | (probability < F.lit(0.0))
        | (probability > F.lit(1.0))
    )
    if scored.filter(invalid_probability).limit(1).count() > 0:
        raise ValueError(
            "probability must be a two-element finite vector with a value in [0, 1]"
        )

    predictions = scored.select(
        F.col(ID_COLUMN),
        probability.alias(_DEFAULT_PROBABILITY_COLUMN),
    ).join(envelope, on=ID_COLUMN, how="inner")

    probability_default = F.col(_DEFAULT_PROBABILITY_COLUMN)
    threshold = F.lit(float(model.decision_threshold))
    values_by_column = {
        "schema_version": F.lit(PREDICTION_MESSAGE_SCHEMA_VERSION),
        "application_id": F.col("application_id"),
        "event_time": F.col("event_time"),
        "ingest_time": F.col("ingest_time"),
        "prediction_time": F.lit(prediction_time_text),
        "probability_default": probability_default,
        "prediction": F.when(probability_default >= threshold, F.lit(1)).otherwise(F.lit(0)),
        "risk_band": F.when(probability_default < F.lit(_LOW_RISK_BOUNDARY), F.lit("LOW"))
        .when(probability_default < threshold, F.lit("MEDIUM"))
        .otherwise(F.lit("HIGH")),
        "model_version": F.lit(model.model_version),
    }
    assert tuple(values_by_column) == PREDICTION_MESSAGE_COLUMNS
    return predictions.select(
        *[
            values_by_column[field.name].cast(field.dataType).alias(field.name)
            for field in PREDICTION_MESSAGE_SCHEMA.fields
        ]
    )
