from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType

from credit_default.config import AppConfig, ModelConfig, MySQLConfig, SplitConfig
from credit_default.features import MODEL_FEATURE_COLUMNS
from credit_default.model_artifacts import (
    METADATA_FILENAME,
    MODEL_COMPARISON_COLUMNS,
    MODEL_COMPARISON_SCHEMA,
    PIPELINE_DIRNAME,
    REQUIRED_METADATA_KEYS,
    build_model_metadata,
    comparison_records,
    verify_reloaded_pipeline,
    write_model_artifacts,
)
from credit_default.model_builder import train_and_compare
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_CSV_SCHEMA
from credit_default.splitting import SPLIT_COLUMN


def _model_config() -> ModelConfig:
    return ModelConfig(
        model_version="s3-test",
        output_dir=Path("/tmp/s3-test-model"),
        utilization_cap=1.3836,
        debt_ratio_cap=6178.0,
        validation_min_recall=0.5,
        threshold_step=0.05,
        lr_reg_param=0.01,
        lr_max_iter=5,
        gbt_max_depth=2,
        gbt_max_iter=2,
        gbt_step_size=0.1,
        seed=42,
    )


def _raw_rows(start_id: int, count: int) -> list[tuple[object, ...]]:
    rows: list[tuple[object, ...]] = []
    for index in range(count):
        rows.append(
            (
                start_id + index,
                index % 2,
                0.1 + 0.19 * index,
                24 + 2 * index,
                index % 3,
                150.0 + 80.0 * index,
                None if index == 3 else 1900.0 + 160.0 * index,
                1 + index % 5,
                index % 2,
                index % 3,
                (index + 1) % 2,
                None if index == 4 else index % 3,
            )
        )
    return rows


@pytest.fixture(scope="module")
def config_with_secret() -> AppConfig:
    return AppConfig(
        app_env="test",
        project_root=Path("/tmp/project"),
        spark_master="local[2]",
        raw_training_path="file:///tmp/raw-train.csv",
        raw_test_path="file:///tmp/raw-test.csv",
        cleaned_data_path="file:///tmp/cleaned",
        replay_data_path="file:///tmp/replay",
        split=SplitConfig(
            seed=42, train_ratio=0.70, validation_ratio=0.15, test_ratio=0.15
        ),
        mysql=MySQLConfig(
            host="127.0.0.1",
            port=3306,
            database="credit_default",
            user="credit_user",
            password="s3-secret",
        ),
        model=_model_config(),
    )


@pytest.fixture(scope="module")
def trained_artifact_context(spark):
    train = spark.createDataFrame(_raw_rows(1, 18), schema=RAW_CSV_SCHEMA).withColumn(
        SPLIT_COLUMN, F.lit("train")
    )
    validation = spark.createDataFrame(
        _raw_rows(101, 10), schema=RAW_CSV_SCHEMA
    ).withColumn(SPLIT_COLUMN, F.lit("validation"))
    test = spark.createDataFrame(_raw_rows(201, 10), schema=RAW_CSV_SCHEMA).withColumn(
        SPLIT_COLUMN, F.lit("test")
    )
    result = train_and_compare(train, validation, test, _model_config())
    return result, test


def _metadata(result, config: AppConfig, *, test_count: int = 20) -> dict[str, object]:
    return build_model_metadata(
        result,
        config=config,
        spark_version="3.5.5",
        trained_at="2026-12-15T08:00:00+00:00",
        train_count=100,
        validation_count=20,
        test_count=test_count,
        positive_rate=0.08,
    )


def test_metadata_contains_required_fields_without_secrets(
    trained_artifact_context, config_with_secret
):
    result, _ = trained_artifact_context
    metadata = _metadata(result, config_with_secret)
    best = next(
        candidate for candidate in result.candidates if candidate.name == result.best_name
    )

    assert REQUIRED_METADATA_KEYS <= set(metadata)
    assert metadata["feature_columns"] == list(MODEL_FEATURE_COLUMNS)
    assert ID_COLUMN not in metadata["feature_columns"]
    assert LABEL_COLUMN not in metadata["feature_columns"]
    assert metadata["model_version"] == "s3-test"
    assert metadata["model_name"] == result.best_name
    assert metadata["model_type"] == best.model_type
    assert metadata["imbalance_strategy"] == best.imbalance_strategy
    assert metadata["decision_threshold"] == pytest.approx(result.test_metrics.threshold)
    assert metadata["utilization_cap"] == pytest.approx(config_with_secret.model.utilization_cap)
    assert metadata["debt_ratio_cap"] == pytest.approx(config_with_secret.model.debt_ratio_cap)
    assert metadata["train_count"] == 100
    assert metadata["validation_count"] == 20
    assert metadata["test_count"] == 20
    assert metadata["positive_rate"] == pytest.approx(0.08)
    assert metadata["validation_metrics"] == best.validation_metrics.to_dict()
    assert metadata["test_metrics"] == result.test_metrics.to_dict()
    assert metadata["candidate_validation"] == {
        candidate.name: candidate.validation_metrics.to_dict()
        for candidate in result.candidates
    }
    assert "s3-secret" not in json.dumps(metadata)
    assert "mysql" not in metadata["training_config"]
    assert "password" not in json.dumps(metadata["training_config"])


def test_training_config_only_contains_safe_model_inputs(
    trained_artifact_context, config_with_secret
):
    result, _ = trained_artifact_context
    metadata = _metadata(result, config_with_secret)
    training_config = metadata["training_config"]

    assert set(training_config) == {"app_env", "spark_master", "split", "model"}
    assert training_config["app_env"] == "test"
    assert training_config["spark_master"] == "local[2]"
    assert training_config["split"] == asdict(config_with_secret.split)
    expected_model = asdict(config_with_secret.model)
    expected_model["output_dir"] = str(config_with_secret.model.output_dir)
    assert training_config["model"] == expected_model


def test_write_model_artifacts_is_repeatable_and_metadata_is_stable(
    trained_artifact_context, config_with_secret, tmp_path
):
    result, _ = trained_artifact_context
    metadata = _metadata(result, config_with_secret)

    first = write_model_artifacts(result.best_pipeline, metadata, tmp_path)
    pipeline_dir = tmp_path / PIPELINE_DIRNAME
    metadata_path = tmp_path / METADATA_FILENAME
    assert first == {
        "model_dir": str(pipeline_dir),
        "metadata_path": str(metadata_path),
    }
    assert pipeline_dir.is_dir()
    assert metadata_path.is_file()

    stale_file = pipeline_dir / "stale.txt"
    stale_file.write_text("stale", encoding="utf-8")
    second = write_model_artifacts(result.best_pipeline, metadata, tmp_path)

    assert second == first
    assert not stale_file.exists()
    assert metadata_path.read_text(encoding="utf-8") == (
        json.dumps(metadata, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    )


def test_write_model_artifacts_rejects_missing_required_keys(
    trained_artifact_context, config_with_secret, tmp_path
):
    result, _ = trained_artifact_context
    metadata = _metadata(result, config_with_secret)
    del metadata["spark_version"]

    with pytest.raises(ValueError, match="spark_version"):
        write_model_artifacts(result.best_pipeline, metadata, tmp_path)


@pytest.mark.parametrize("leaked_column", [ID_COLUMN, LABEL_COLUMN])
def test_write_model_artifacts_rejects_feature_leakage(
    trained_artifact_context, config_with_secret, tmp_path, leaked_column
):
    result, _ = trained_artifact_context
    metadata = _metadata(result, config_with_secret)
    metadata["feature_columns"] = [*metadata["feature_columns"], leaked_column]

    with pytest.raises(ValueError, match=leaked_column):
        write_model_artifacts(result.best_pipeline, metadata, tmp_path)


def test_reloaded_pipeline_matches_original_predictions(
    trained_artifact_context, config_with_secret, tmp_path
):
    result, test_df = trained_artifact_context
    metadata = _metadata(result, config_with_secret, test_count=test_df.count())
    write_model_artifacts(result.best_pipeline, metadata, tmp_path)

    verification = verify_reloaded_pipeline(
        result.best_pipeline,
        tmp_path,
        test_df,
        decision_threshold=metadata["decision_threshold"],
    )

    assert verification["compared_count"] == test_df.count()
    assert verification["max_probability_diff"] <= 1e-6
    assert verification["default_prediction_mismatches"] == 0
    assert verification["threshold_prediction_mismatches"] == 0


def test_comparison_records_are_fixed_five_rows_with_only_two_best_flags(
    trained_artifact_context, config_with_secret
):
    result, _ = trained_artifact_context
    records = comparison_records(
        result,
        config=config_with_secret,
        spark_version="3.5.5",
        trained_at="2026-12-15T08:00:00+00:00",
    )

    assert len(records) == 5
    assert [record["evaluation_split"] for record in records] == [
        "validation",
        "validation",
        "validation",
        "validation",
        "test",
    ]
    assert [record["model_name"] for record in records] == [
        *[candidate.name for candidate in result.candidates],
        result.best_name,
    ]
    assert [record["is_best"] for record in records] == [
        1 if candidate.name == result.best_name else 0
        for candidate in result.candidates
    ] + [1]

    best_test = records[-1]
    assert best_test["decision_threshold"] == pytest.approx(
        result.test_metrics.threshold
    )
    for field in (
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
    ):
        assert best_test[field] == result.test_metrics.to_dict()[field]


def test_model_comparison_schema_matches_fixed_columns():
    assert MODEL_COMPARISON_COLUMNS == (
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
    assert [field.name for field in MODEL_COMPARISON_SCHEMA.fields] == list(
        MODEL_COMPARISON_COLUMNS
    )
    types_by_name = {
        field.name: field.dataType for field in MODEL_COMPARISON_SCHEMA.fields
    }
    for column in (
        "model_version",
        "model_name",
        "evaluation_split",
        "model_type",
        "imbalance_strategy",
        "spark_version",
        "trained_at",
    ):
        assert isinstance(types_by_name[column], StringType)
    for column in (
        "decision_threshold",
        "auc",
        "ks",
        "accuracy",
        "precision",
        "recall",
        "f1",
    ):
        assert isinstance(types_by_name[column], DoubleType)
    for column in ("tp", "fp", "tn", "fn"):
        assert isinstance(types_by_name[column], LongType)
    assert isinstance(types_by_name["is_best"], IntegerType)
