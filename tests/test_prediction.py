from __future__ import annotations

import json
import shutil
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.feature import (
    ImputerModel,
    SQLTransformer,
    StandardScalerModel,
    VectorAssembler,
)
from pyspark.ml.linalg import VectorUDT
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from credit_default.cleaning import build_cleaning_sql
from credit_default.config import ModelConfig
from credit_default.features import (
    MODEL_FEATURE_COLUMNS,
    build_feature_sql,
    build_feature_stages,
)
from credit_default.model_artifacts import (
    METADATA_FILENAME,
    PIPELINE_DIRNAME,
    REQUIRED_METADATA_KEYS,
    write_model_artifacts,
)
from credit_default.prediction import (
    LoadedPredictionModel,
    load_prediction_model,
    predict_dataframe,
)
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RAW_CSV_SCHEMA,
    RAW_MESSAGE_SCHEMA,
)

_MODEL_VERSION = "s3-test"
_THRESHOLD = 0.67
_PREDICTION_TIME = datetime(
    2026,
    12,
    15,
    10,
    30,
    0,
    123000,
    tzinfo=timezone(timedelta(hours=8)),
)
_PREDICTION_TIME_TEXT = "2026-12-15T10:30:00.123+08:00"
_PROBABILITY_COLUMN = "probability"


def _model_config() -> ModelConfig:
    return ModelConfig(
        model_version=_MODEL_VERSION,
        output_dir=Path("/tmp/s5-model"),
        utilization_cap=1.3836,
        debt_ratio_cap=6178.0,
        validation_min_recall=0.60,
        threshold_step=0.01,
        lr_reg_param=0.01,
        lr_max_iter=10,
        gbt_max_depth=2,
        gbt_max_iter=2,
        gbt_step_size=0.1,
        seed=42,
    )


def _training_frame(spark: SparkSession) -> DataFrame:
    rows = [
        (1, 0, 0.10, 25, 0, 100.0, None, 1, 0, 0, 0, None),
        (2, 0, 0.25, 30, 1, 300.0, 3000.0, 2, 0, 1, 0, 1),
        (3, 1, 0.45, 35, 2, 700.0, 5000.0, 4, 1, 0, 1, 2),
        (4, 0, 0.65, 40, 0, 1000.0, 7000.0, 3, 0, 1, 0, 0),
        (5, 1, 0.85, 45, 1, 1500.0, 9000.0, 6, 1, 2, 1, 3),
        (6, 0, 1.10, 50, 2, 2000.0, 11000.0, 5, 0, 0, 2, 1),
        (7, 1, 1.35, 55, 3, 2500.0, 13000.0, 7, 1, 1, 0, 2),
        (8, 0, 0.30, 28, 0, 500.0, 4000.0, 2, 0, 0, 1, None),
        (9, 0, 0.50, 33, 1, 900.0, 6000.0, 4, 1, 1, 0, 1),
        (10, 1, 0.70, 38, 2, 1300.0, 8000.0, 6, 1, 2, 1, 2),
    ]
    return spark.createDataFrame(rows, schema=RAW_CSV_SCHEMA)


@pytest.fixture(scope="module")
def fitted_preprocessor(spark: SparkSession) -> PipelineModel:
    return Pipeline(stages=build_feature_stages(_model_config())).fit(
        _training_frame(spark)
    )


def _metadata() -> dict[str, object]:
    metadata: dict[str, object] = {
        "model_version": _MODEL_VERSION,
        "model_name": "test-candidate",
        "model_type": "logistic_regression",
        "imbalance_strategy": "none",
        "feature_columns": list(MODEL_FEATURE_COLUMNS),
        "label_column": LABEL_COLUMN,
        "decision_threshold": _THRESHOLD,
        "utilization_cap": 1.3836,
        "debt_ratio_cap": 6178.0,
        "spark_version": "3.5.1",
        "trained_at": "2026-12-15T00:00:00+00:00",
        "train_count": 10,
        "validation_count": 2,
        "test_count": 2,
        "positive_rate": 0.4,
        "training_config": {},
        "validation_metrics": {},
        "test_metrics": {},
        "candidate_validation": {},
    }
    assert set(metadata) == REQUIRED_METADATA_KEYS
    return metadata


def _probability_case_sql() -> str:
    return (
        "CASE `row_id` "
        "WHEN 'r-low' THEN 0.199 "
        "WHEN 'r-boundary' THEN 0.20 "
        "WHEN 'r-mid' THEN 0.669 "
        "WHEN 'r-threshold' THEN 0.67 "
        "WHEN 'r-high' THEN 0.671 "
        "ELSE 0.5 END"
    )


def _boundary_pipeline(preprocessor_stages: list[object]) -> PipelineModel:
    case_sql = _probability_case_sql()
    probability_sql = SQLTransformer(
        statement=(
            "SELECT *,\n"
            "  CASE\n"
            f"    WHEN `{LABEL_COLUMN}` IS NOT NULL THEN CAST(NULL AS DOUBLE)\n"
            "    WHEN `scaled_features` IS NULL THEN CAST(NULL AS DOUBLE)\n"
            f"    ELSE {case_sql}\n"
            "  END AS `_positive_probability`,\n"
            "  CASE\n"
            f"    WHEN `{LABEL_COLUMN}` IS NOT NULL THEN CAST(NULL AS DOUBLE)\n"
            "    WHEN `scaled_features` IS NULL THEN CAST(NULL AS DOUBLE)\n"
            f"    ELSE 1.0 - ({case_sql})\n"
            "  END AS `_negative_probability`\n"
            "FROM __THIS__"
        )
    )
    probability_vector = VectorAssembler(
        inputCols=["_negative_probability", "_positive_probability"],
        outputCol=_PROBABILITY_COLUMN,
        handleInvalid="keep",
    )
    default_prediction = SQLTransformer(
        statement=(
            "SELECT *,\n"
            "  CASE WHEN `_positive_probability` >= 0.5 THEN 1 ELSE 0 END AS `prediction`\n"
            "FROM __THIS__"
        )
    )
    return PipelineModel(
        stages=[
            *preprocessor_stages,
            probability_sql,
            probability_vector,
            default_prediction,
        ]
    )


@pytest.fixture(scope="module")
def artifact_template(
    tmp_path_factory: pytest.TempPathFactory,
    fitted_preprocessor: PipelineModel,
) -> Path:
    root = tmp_path_factory.mktemp("s5-prediction-artifact")
    write_model_artifacts(
        _boundary_pipeline(fitted_preprocessor.stages),
        _metadata(),
        root,
    )
    return root


@pytest.fixture
def artifact_dir(tmp_path: Path, artifact_template: Path) -> Path:
    destination = tmp_path / "model_artifact"
    shutil.copytree(artifact_template, destination)
    return destination


def _stream_input_schema() -> StructType:
    feature_fields = {
        field.name: field
        for field in RAW_MESSAGE_SCHEMA.fields
        if field.name in FEATURE_COLUMNS
    }
    return StructType(
        [
            StructField(ID_COLUMN, StringType(), True),
            StructField("application_id", StringType(), True),
            StructField("event_time", StringType(), True),
            StructField("ingest_time", StringType(), True),
            *[
                StructField(
                    column,
                    feature_fields[column].dataType,
                    True,
                )
                for column in FEATURE_COLUMNS
            ],
        ]
    )


def _features(value: object = None) -> dict[str, object]:
    values: dict[str, object] = {
        "RevolvingUtilizationOfUnsecuredLines": 0.45,
        "age": 35,
        "NumberOfTime30-59DaysPastDueNotWorse": 1,
        "DebtRatio": 500.0,
        "MonthlyIncome": 5000.0,
        "NumberOfOpenCreditLinesAndLoans": 4,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    }
    if value is not None:
        return {column: value for column in FEATURE_COLUMNS}
    return values


def _input_row(
    row_id: str | None,
    application_id: str | None,
    *,
    features: dict[str, object] | None = None,
    event_time: str = "2026-12-15T10:00:00.000+08:00",
    ingest_time: str = "2026-12-15T10:01:00.000+08:00",
) -> dict[str, object]:
    return {
        ID_COLUMN: row_id,
        "application_id": application_id,
        "event_time": event_time,
        "ingest_time": ingest_time,
        **(_features() if features is None else features),
    }


def _boundary_input_frame(spark: SparkSession) -> DataFrame:
    rows = [
        _input_row(
            "r-low",
            "app-low",
            event_time="2026-12-15T10:00:01.000+08:00",
            ingest_time="2026-12-15T10:01:01.000+08:00",
        ),
        _input_row(
            "r-boundary",
            "app-boundary",
            event_time="2026-12-15T10:00:02.000+08:00",
            ingest_time="2026-12-15T10:01:02.000+08:00",
        ),
        _input_row(
            "r-mid",
            "app-mid",
            event_time="2026-12-15T10:00:03.000+08:00",
            ingest_time="2026-12-15T10:01:03.000+08:00",
        ),
        _input_row(
            "r-threshold",
            "app-threshold",
            event_time="2026-12-15T10:00:04.000+08:00",
            ingest_time="2026-12-15T10:01:04.000+08:00",
        ),
        _input_row(
            "r-high",
            "app-high",
            event_time="2026-12-15T10:00:05.000+08:00",
            ingest_time="2026-12-15T10:01:05.000+08:00",
        ),
        _input_row(
            "r-null",
            "app-null",
            features=_features(None),
            event_time="2026-12-15T10:00:06.000+08:00",
            ingest_time="2026-12-15T10:01:06.000+08:00",
        ),
    ]
    return spark.createDataFrame(rows, schema=_stream_input_schema())


def _single_input_frame(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [_input_row("r-static", "app-static")],
        schema=_stream_input_schema(),
    )


def _write_metadata(model_dir: Path, metadata: dict[str, object]) -> None:
    (model_dir / METADATA_FILENAME).write_text(
        json.dumps(metadata, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )


def test_load_prediction_model_loads_saved_pipeline_without_fitting(
    artifact_dir: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def fail_fit(*args: object, **kwargs: object) -> None:
        raise AssertionError("prediction model must not be refitted")

    load_paths: list[str] = []
    original_load = PipelineModel.load

    def tracked_load(path: str) -> PipelineModel:
        load_paths.append(path)
        return original_load(path)

    monkeypatch.setattr(Pipeline, "fit", fail_fit)
    monkeypatch.setattr(PipelineModel, "load", staticmethod(tracked_load))

    loaded = load_prediction_model(
        artifact_dir,
        expected_model_version=_MODEL_VERSION,
    )

    assert load_paths == [(artifact_dir / PIPELINE_DIRNAME).resolve().as_uri()]
    assert isinstance(loaded.pipeline, PipelineModel)
    assert loaded.model_version == _MODEL_VERSION
    assert loaded.decision_threshold == pytest.approx(_THRESHOLD)
    assert loaded.feature_columns == MODEL_FEATURE_COLUMNS
    assert [type(stage) for stage in loaded.pipeline.stages[:5]] == [
        SQLTransformer,
        SQLTransformer,
        ImputerModel,
        VectorAssembler,
        StandardScalerModel,
    ]
    assert loaded.pipeline.stages[0].getStatement() == build_cleaning_sql()
    assert loaded.pipeline.stages[1].getStatement() == build_feature_sql(
        _model_config()
    )


def test_load_prediction_model_rejects_expected_version_mismatch(
    artifact_dir: Path,
) -> None:
    with pytest.raises(ValueError, match="model_version"):
        load_prediction_model(
            artifact_dir,
            expected_model_version="different-version",
        )


def test_load_prediction_model_rejects_missing_required_metadata(
    artifact_dir: Path,
) -> None:
    metadata = _metadata()
    del metadata["spark_version"]
    _write_metadata(artifact_dir, metadata)

    with pytest.raises(ValueError, match="spark_version"):
        load_prediction_model(artifact_dir)


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        pytest.param(
            "feature_columns",
            list(MODEL_FEATURE_COLUMNS[:-1]),
            id="feature-columns-missing",
        ),
        pytest.param(
            "feature_columns",
            list(MODEL_FEATURE_COLUMNS[::-1]),
            id="feature-columns-reordered",
        ),
        pytest.param(
            "feature_columns",
            [*MODEL_FEATURE_COLUMNS, ID_COLUMN],
            id="feature-columns-id-leak",
        ),
        pytest.param(
            "feature_columns",
            [*MODEL_FEATURE_COLUMNS, LABEL_COLUMN],
            id="feature-columns-label-leak",
        ),
        ("label_column", ID_COLUMN),
        ("decision_threshold", 0.20),
        ("decision_threshold", 0.10),
        ("decision_threshold", 1.01),
        ("decision_threshold", float("nan")),
        ("decision_threshold", True),
        ("decision_threshold", "0.67"),
        ("model_version", ""),
        ("model_version", "   "),
        ("model_version", 123),
    ],
)
def test_load_prediction_model_rejects_invalid_metadata(
    artifact_dir: Path,
    field_name: str,
    value: object,
) -> None:
    metadata = _metadata()
    metadata[field_name] = value
    _write_metadata(artifact_dir, metadata)

    with pytest.raises(ValueError):
        load_prediction_model(artifact_dir)


def test_predict_dataframe_restores_envelope_and_uses_metadata_threshold(
    spark: SparkSession,
    artifact_dir: Path,
) -> None:
    model = load_prediction_model(artifact_dir)
    input_df = _boundary_input_frame(spark)

    result = predict_dataframe(
        input_df,
        model,
        prediction_time=_PREDICTION_TIME,
    )

    assert result.columns == list(PREDICTION_MESSAGE_COLUMNS)
    assert len(result.schema.fields) == len(PREDICTION_MESSAGE_SCHEMA.fields)
    for actual, expected in zip(
        result.schema.fields,
        PREDICTION_MESSAGE_SCHEMA.fields,
        strict=True,
    ):
        assert actual.name == expected.name
        assert actual.dataType == expected.dataType

    source_by_application = {
        row["application_id"]: row for row in input_df.collect()
    }
    rows = {row["application_id"]: row for row in result.collect()}
    expected = {
        "app-low": (0.199, 0, "LOW"),
        "app-boundary": (0.20, 0, "MEDIUM"),
        "app-mid": (0.669, 0, "MEDIUM"),
        "app-threshold": (0.67, 1, "HIGH"),
        "app-high": (0.671, 1, "HIGH"),
        "app-null": (0.5, 0, "MEDIUM"),
    }

    assert set(rows) == set(expected)
    for application_id, (probability, prediction, risk_band) in expected.items():
        row = rows[application_id]
        source = source_by_application[application_id]
        assert row["schema_version"] == PREDICTION_MESSAGE_SCHEMA_VERSION
        assert row["event_time"] == source["event_time"]
        assert row["ingest_time"] == source["ingest_time"]
        assert row["prediction_time"] == _PREDICTION_TIME_TEXT
        assert row["probability_default"] == pytest.approx(probability, abs=1e-12)
        assert row["prediction"] == prediction
        assert row["risk_band"] == risk_band
        assert row["model_version"] == _MODEL_VERSION

    assert rows["app-null"]["probability_default"] == pytest.approx(0.5)
    for forbidden in (ID_COLUMN, LABEL_COLUMN, "probability", "scaled_features"):
        assert forbidden not in result.columns


def test_predict_dataframe_calls_full_pipeline_without_leaking_input_label(
    spark: SparkSession,
    artifact_dir: Path,
) -> None:
    class SpyPipeline:
        def __init__(self, pipeline: PipelineModel) -> None:
            self.pipeline = pipeline
            self.transform_calls = 0

        def transform(self, frame: DataFrame) -> DataFrame:
            self.transform_calls += 1
            return self.pipeline.transform(frame)

    loaded = load_prediction_model(artifact_dir)
    spy = SpyPipeline(loaded.pipeline)
    model = replace(loaded, pipeline=spy)
    input_df = _single_input_frame(spark).withColumn(
        LABEL_COLUMN, F.lit(1)
    ).withColumn("_debug", F.lit("must-not-leak"))

    result = predict_dataframe(
        input_df,
        model,
        prediction_time=_PREDICTION_TIME,
    )

    assert spy.transform_calls == 1
    assert result.columns == list(PREDICTION_MESSAGE_COLUMNS)
    assert result.count() == 1
    assert LABEL_COLUMN not in result.columns
    assert "_debug" not in result.columns


def test_predict_dataframe_rejects_null_or_blank_row_id(
    spark: SparkSession,
    artifact_dir: Path,
) -> None:
    model = load_prediction_model(artifact_dir)

    for row_id in (None, "", "   "):
        frame = spark.createDataFrame(
            [_input_row(row_id, "app-invalid")],
            schema=_stream_input_schema(),
        )
        with pytest.raises(ValueError, match=ID_COLUMN):
            predict_dataframe(frame, model, prediction_time=_PREDICTION_TIME)


def test_predict_dataframe_rejects_duplicate_row_id(
    spark: SparkSession,
    artifact_dir: Path,
) -> None:
    model = load_prediction_model(artifact_dir)
    frame = spark.createDataFrame(
        [
            _input_row("duplicate", "app-one"),
            _input_row("duplicate", "app-two"),
        ],
        schema=_stream_input_schema(),
    )

    with pytest.raises(ValueError, match=ID_COLUMN):
        predict_dataframe(frame, model, prediction_time=_PREDICTION_TIME)


@pytest.mark.parametrize(
    "missing_column",
    [ID_COLUMN, "application_id", "event_time", "ingest_time", "age"],
)
def test_predict_dataframe_rejects_missing_required_columns(
    spark: SparkSession,
    artifact_dir: Path,
    missing_column: str,
) -> None:
    model = load_prediction_model(artifact_dir)
    frame = _single_input_frame(spark).drop(missing_column)

    with pytest.raises(ValueError, match=missing_column):
        predict_dataframe(frame, model, prediction_time=_PREDICTION_TIME)


class _StaticProbabilityPipeline:
    def __init__(self, values: tuple[float, ...] | None) -> None:
        self._values = values

    def transform(self, frame: DataFrame) -> DataFrame:
        if self._values is None:
            return frame.withColumn(
                _PROBABILITY_COLUMN,
                F.lit(None).cast(VectorUDT()),
            )

        prepared = frame
        columns: list[str] = []
        for index, value in enumerate(self._values):
            column = f"_test_probability_{index}"
            prepared = prepared.withColumn(column, F.lit(float(value)))
            columns.append(column)
        return VectorAssembler(
            inputCols=columns,
            outputCol=_PROBABILITY_COLUMN,
            handleInvalid="keep",
        ).transform(prepared)


def _static_model(values: tuple[float, ...] | None) -> LoadedPredictionModel:
    return LoadedPredictionModel(
        pipeline=_StaticProbabilityPipeline(values),  # type: ignore[arg-type]
        model_version=_MODEL_VERSION,
        decision_threshold=_THRESHOLD,
        feature_columns=MODEL_FEATURE_COLUMNS,
    )


@pytest.mark.parametrize(
    "values",
    [
        pytest.param(None, id="null-vector"),
        pytest.param((0.5,), id="vector-too-short"),
        pytest.param((0.1, 0.5, 0.4), id="vector-too-long"),
        pytest.param((0.1, float("nan")), id="nan-probability"),
        pytest.param((0.1, float("inf")), id="positive-infinity"),
        pytest.param((0.9, float("-inf")), id="negative-infinity"),
        pytest.param((0.1, -0.1), id="probability-below-zero"),
        pytest.param((0.1, 1.1), id="probability-above-one"),
    ],
)
def test_predict_dataframe_rejects_invalid_probability(
    spark: SparkSession,
    values: tuple[float, ...] | None,
) -> None:
    with pytest.raises(ValueError, match="probability"):
        predict_dataframe(
            _single_input_frame(spark),
            _static_model(values),
            prediction_time=_PREDICTION_TIME,
        )
