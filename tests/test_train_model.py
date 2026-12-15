from __future__ import annotations

import json
import re
from datetime import datetime
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from credit_default.cleaning import CLEANING_FLAG_COLUMNS
from credit_default.config import AppConfig, ModelConfig, MySQLConfig, PROJECT_ROOT, SplitConfig
from credit_default.evaluation import BinaryMetrics
from credit_default.features import MODEL_FEATURE_COLUMNS
from credit_default.model_artifacts import (
    METADATA_FILENAME,
    MODEL_COMPARISON_COLUMNS,
    MODEL_COMPARISON_TABLE,
    PIPELINE_DIRNAME,
)
from credit_default.model_builder import CANDIDATE_NAMES, CandidateResult, ModelComparisonResult
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_CSV_SCHEMA
from credit_default.splitting import SPLIT_COLUMN
from jobs import train_model


def _raw_rows(start_id: int, count: int) -> list[tuple[object, ...]]:
    rows: list[tuple[object, ...]] = []
    for index in range(count):
        rows.append(
            (
                start_id + index,
                index % 2,
                0.1 + 0.17 * index,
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


def _split_frame(spark, rows, split: str):
    frame = spark.createDataFrame(rows, schema=RAW_CSV_SCHEMA)
    for flag_column in CLEANING_FLAG_COLUMNS:
        frame = frame.withColumn(flag_column, F.lit(False))
    return frame.withColumn(SPLIT_COLUMN, F.lit(split))


def _write_cleaned(
    spark,
    path: Path,
    *,
    train_count: int = 24,
    validation_count: int = 12,
    test_count: int = 12,
) -> Path:
    frames = [
        _split_frame(spark, _raw_rows(1, train_count), "train"),
        _split_frame(
            spark, _raw_rows(1001, validation_count), "validation"
        ),
        _split_frame(spark, _raw_rows(2001, test_count), "test"),
    ]
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame)
    combined.write.mode("overwrite").parquet(path.as_uri())
    return path


def _app_config(tmp_path: Path, cleaned_path: Path) -> AppConfig:
    return AppConfig(
        app_env="test",
        project_root=tmp_path,
        spark_master="local[2]",
        raw_training_path=(tmp_path / "missing-cs-training.csv").as_uri(),
        raw_test_path=(tmp_path / "missing-cs-test.csv").as_uri(),
        cleaned_data_path=cleaned_path.as_uri(),
        replay_data_path=(tmp_path / "replay").as_uri(),
        split=SplitConfig(
            seed=42,
            train_ratio=0.70,
            validation_ratio=0.15,
            test_ratio=0.15,
        ),
        mysql=MySQLConfig(
            host="127.0.0.1",
            port=3306,
            database="credit_default",
            user="credit_user",
            password="s3-db-password",
        ),
        model=ModelConfig(
            model_version="s3-test",
            output_dir=tmp_path / "default-model",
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
        ),
    )


def _metrics(
    *,
    threshold: float = 0.5,
    auc: float = 0.8,
    f1: float = 0.7,
    precision: float = 0.65,
) -> BinaryMetrics:
    return BinaryMetrics(
        threshold=threshold,
        auc=auc,
        ks=0.45,
        accuracy=0.8,
        precision=precision,
        recall=0.72,
        f1=f1,
        tp=7,
        fp=3,
        tn=90,
        fn=2,
    )


def _fake_comparison_result() -> ModelComparisonResult:
    metadata = {
        "lr_unweighted": ("logistic_regression", "none"),
        "lr_weighted": ("logistic_regression", "class_weight"),
        "gbt_unweighted": ("gbt_classifier", "none"),
        "gbt_weighted": ("gbt_classifier", "class_weight"),
    }
    candidates = tuple(
        CandidateResult(
            name=name,
            model_type=metadata[name][0],
            imbalance_strategy=metadata[name][1],
            validation_metrics=_metrics(auc=0.75 + index * 0.01),
            pipeline=None,  # type: ignore[arg-type]
        )
        for index, name in enumerate(CANDIDATE_NAMES)
    )
    return ModelComparisonResult(
        candidates=candidates,
        best_name="gbt_weighted",
        test_metrics=_metrics(threshold=0.35, auc=0.79, f1=0.68),
    )


def test_load_cleaned_splits_uses_persisted_split_only(spark, tmp_path: Path) -> None:
    train = _split_frame(spark, _raw_rows(1, 2), "train")
    validation = _split_frame(spark, _raw_rows(101, 1), "validation")
    test = _split_frame(spark, _raw_rows(201, 1), "test")
    combined = train.unionByName(validation).unionByName(test)
    path = tmp_path / "cleaned"
    combined.write.mode("overwrite").parquet(path.as_uri())

    splits = train_model.load_cleaned_splits(spark, path.as_uri())

    assert splits.train.count() == 2
    assert splits.validation.count() == 1
    assert splits.test.count() == 1
    assert {row[SPLIT_COLUMN] for row in splits.train.select(SPLIT_COLUMN).collect()} == {
        "train"
    }
    assert {
        row[SPLIT_COLUMN] for row in splits.validation.select(SPLIT_COLUMN).collect()
    } == {"validation"}
    assert {row[SPLIT_COLUMN] for row in splits.test.select(SPLIT_COLUMN).collect()} == {
        "test"
    }


def test_load_cleaned_splits_rejects_missing_required_column(
    spark, tmp_path: Path
) -> None:
    path = _write_cleaned(spark, tmp_path / "cleaned")
    persisted = spark.read.parquet(path.as_uri()).drop("MonthlyIncome")
    missing_path = tmp_path / "missing-column"
    persisted.write.mode("overwrite").parquet(missing_path.as_uri())

    with pytest.raises(ValueError, match="MonthlyIncome"):
        train_model.load_cleaned_splits(spark, missing_path.as_uri())


def test_load_cleaned_splits_rejects_duplicate_row_id(spark, tmp_path: Path) -> None:
    train = _split_frame(spark, _raw_rows(1, 2), "train")
    validation = _split_frame(spark, _raw_rows(1, 1), "validation")
    test = _split_frame(spark, _raw_rows(201, 1), "test")
    path = tmp_path / "duplicate"
    train.unionByName(validation).unionByName(test).write.mode("overwrite").parquet(
        path.as_uri()
    )

    with pytest.raises(ValueError, match="row_id"):
        train_model.load_cleaned_splits(spark, path.as_uri())


def test_load_cleaned_splits_rejects_null_row_id(spark, tmp_path: Path) -> None:
    frame = _write_cleaned(spark, tmp_path / "source")
    persisted = spark.read.parquet(frame.as_uri()).withColumn(
        ID_COLUMN,
        F.when(F.col(ID_COLUMN) == 1, F.lit(None).cast("int")).otherwise(
            F.col(ID_COLUMN)
        ),
    )
    path = tmp_path / "null-id"
    persisted.write.mode("overwrite").parquet(path.as_uri())

    with pytest.raises(ValueError, match="row_id"):
        train_model.load_cleaned_splits(spark, path.as_uri())


@pytest.mark.parametrize("bad_split", ["holdout", None])
def test_load_cleaned_splits_rejects_null_or_invalid_split(
    spark, tmp_path: Path, bad_split: str | None
) -> None:
    source = _write_cleaned(spark, tmp_path / "source")
    persisted = spark.read.parquet(source.as_uri()).withColumn(
        SPLIT_COLUMN,
        F.when(F.col(ID_COLUMN) == 1, F.lit(bad_split)).otherwise(F.col(SPLIT_COLUMN)),
    )
    path = tmp_path / f"bad-split-{bad_split}"
    persisted.write.mode("overwrite").parquet(path.as_uri())

    with pytest.raises(ValueError, match="dataset_split"):
        train_model.load_cleaned_splits(spark, path.as_uri())


def test_load_cleaned_splits_rejects_empty_partition(spark, tmp_path: Path) -> None:
    train = _split_frame(spark, _raw_rows(1, 2), "train")
    validation = _split_frame(spark, _raw_rows(101, 1), "validation")
    path = tmp_path / "missing-test"
    train.unionByName(validation).write.mode("overwrite").parquet(path.as_uri())

    with pytest.raises(ValueError, match="empty.*test"):
        train_model.load_cleaned_splits(spark, path.as_uri())


def test_run_training_trains_persists_reads_back_and_writes_summary(
    spark, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cleaned_path = _write_cleaned(spark, tmp_path / "cleaned")
    config = _app_config(tmp_path, cleaned_path)
    captured: dict[str, object] = {}

    def fake_write_dataframe(df, table_name, mode, mysql_config) -> None:
        captured["table_name"] = table_name
        captured["mode"] = mode
        captured["password"] = mysql_config.password
        captured["rows"] = df.collect()

    def fake_read_table(spark_session, table_name, mysql_config):
        assert table_name == MODEL_COMPARISON_TABLE
        assert mysql_config.password == "s3-db-password"
        return spark_session.createDataFrame(
            captured["rows"],
            schema=train_model.MODEL_COMPARISON_SCHEMA,
        )

    monkeypatch.setattr(train_model, "write_dataframe", fake_write_dataframe)
    monkeypatch.setattr(train_model, "read_table", fake_read_table)

    summary_path = tmp_path / "reports" / "model_summary.json"
    summary = train_model.run_training(
        spark,
        config,
        summary_path=summary_path,
    )

    assert captured["table_name"] == MODEL_COMPARISON_TABLE
    assert captured["mode"] == "overwrite"
    assert captured["password"] == "s3-db-password"
    rows = captured["rows"]
    assert len(rows) == 5
    assert sum(int(row["is_best"]) for row in rows) == 2

    pipeline_dir = config.model.output_dir / PIPELINE_DIRNAME
    metadata_path = config.model.output_dir / METADATA_FILENAME
    assert pipeline_dir.is_dir()
    assert metadata_path.is_file()
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    assert metadata["model_version"] == "s3-test"
    assert metadata["feature_columns"] == list(MODEL_FEATURE_COLUMNS)
    assert ID_COLUMN not in metadata["feature_columns"]
    assert LABEL_COLUMN not in metadata["feature_columns"]
    assert datetime.fromisoformat(metadata["trained_at"]).utcoffset() is not None
    assert "s3-db-password" not in json.dumps(metadata)

    assert summary["model_version"] == "s3-test"
    assert summary["best_model_name"] == metadata["model_name"]
    assert summary["train_count"] == 24
    assert summary["validation_count"] == 12
    assert summary["test_count"] == 12
    assert summary["positive_rate"] == pytest.approx(0.5)
    assert summary["mysql_readback_count"] == 5
    assert summary["model_dir"] == str(pipeline_dir)
    assert summary["reload_verification"]["compared_count"] == 12
    assert summary["reload_verification"]["max_probability_diff"] <= 1e-6
    assert summary["reload_verification"]["default_prediction_mismatches"] == 0
    assert summary["reload_verification"]["threshold_prediction_mismatches"] == 0
    assert set(summary["candidate_validation"]) == set(CANDIDATE_NAMES)
    assert "s3-db-password" not in json.dumps(summary)
    assert summary_path.is_file()
    assert json.loads(summary_path.read_text(encoding="utf-8")) == summary


@pytest.mark.parametrize("failure", ["count", "metric"])
def test_run_training_rejects_invalid_mysql_readback(
    spark,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failure: str,
) -> None:
    cleaned_path = _write_cleaned(
        spark,
        tmp_path / "cleaned",
        train_count=4,
        validation_count=2,
        test_count=2,
    )
    config = _app_config(tmp_path, cleaned_path)
    fake_result = _fake_comparison_result()
    captured: dict[str, object] = {}

    monkeypatch.setattr(
        train_model,
        "train_and_compare",
        lambda train, validation, test, model_config: fake_result,
    )
    monkeypatch.setattr(
        train_model,
        "write_model_artifacts",
        lambda pipeline, metadata, output_dir: {
            "model_dir": str(Path(output_dir) / PIPELINE_DIRNAME),
            "metadata_path": str(Path(output_dir) / METADATA_FILENAME),
        },
    )
    monkeypatch.setattr(
        train_model,
        "verify_reloaded_pipeline",
        lambda pipeline, output_dir, evaluation_df, **kwargs: {
            "compared_count": evaluation_df.count(),
            "max_probability_diff": 0.0,
            "default_prediction_mismatches": 0,
            "threshold_prediction_mismatches": 0,
        },
    )

    def fake_write_dataframe(df, table_name, mode, mysql_config) -> None:
        captured["rows"] = df.collect()

    def fake_read_table(spark_session, table_name, mysql_config):
        readback = spark_session.createDataFrame(
            captured["rows"],
            schema=train_model.MODEL_COMPARISON_SCHEMA,
        )
        if failure == "count":
            return readback.limit(4)
        best_test = (F.col("model_name") == fake_result.best_name) & (
            F.col("evaluation_split") == "test"
        )
        return readback.withColumn(
            "auc",
            F.when(best_test, F.lit(0.123)).otherwise(F.col("auc")),
        )

    monkeypatch.setattr(train_model, "write_dataframe", fake_write_dataframe)
    monkeypatch.setattr(train_model, "read_table", fake_read_table)

    summary_path = tmp_path / "summary.json"
    expected_message = "count" if failure == "count" else "auc"
    with pytest.raises(RuntimeError, match=expected_message):
        train_model.run_training(
            spark,
            config,
            output_dir=tmp_path / "artifacts",
            summary_path=summary_path,
        )
    assert not summary_path.exists()


def test_model_comparison_ddl_matches_fixed_schema_contract() -> None:
    ddl = (PROJECT_ROOT / "sql" / "schema.sql").read_text(encoding="utf-8")
    table_match = re.search(
        r"CREATE TABLE IF NOT EXISTS model_comparison \((.*?)\);",
        ddl,
        flags=re.DOTALL,
    )
    assert table_match is not None
    table_body = table_match.group(1)

    for column in MODEL_COMPARISON_COLUMNS:
        assert re.search(
            rf"^[ \t]*`?{re.escape(column)}`?[ \t]+", table_body, re.MULTILINE
        )
    assert "`precision` DOUBLE NOT NULL" in table_body
    assert "PRIMARY KEY (model_name, evaluation_split)" in table_body
