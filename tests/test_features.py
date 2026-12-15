from __future__ import annotations

import math
from dataclasses import replace

import pytest
from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, SQLTransformer, StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from credit_default.cleaning import build_cleaning_sql
from credit_default.config import ModelConfig
from credit_default.features import (
    FEATURES_COLUMN,
    IMPUTED_FEATURE_COLUMNS,
    MODEL_FEATURE_COLUMNS,
    SCALED_FEATURES_COLUMN,
    build_feature_sql,
    build_feature_stages,
)
from credit_default.schemas import (
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_CSV_SCHEMA,
)

EXPECTED_FEATURE_COLUMNS = (
    "revolving_utilization_capped",
    "age",
    "NumberOfTime30-59DaysPastDueNotWorse",
    "debt_ratio_capped",
    "monthly_income_log",
    "NumberOfOpenCreditLinesAndLoans",
    "NumberOfTimes90DaysLate",
    "NumberRealEstateLoansOrLines",
    "NumberOfTime60-89DaysPastDueNotWorse",
    "NumberOfDependents",
    "total_past_due",
    "income_per_person",
    "has_income",
    "has_dependents",
)


def _model_config() -> ModelConfig:
    return ModelConfig(
        model_version="s3-v1",
        output_dir=__import__("pathlib").Path("/tmp/model"),
        utilization_cap=1.3836,
        debt_ratio_cap=6178.0,
        validation_min_recall=0.60,
        threshold_step=0.01,
        lr_reg_param=0.01,
        lr_max_iter=100,
        gbt_max_depth=5,
        gbt_max_iter=50,
        gbt_step_size=0.1,
        seed=42,
    )


def _raw_row(
    row_id: int,
    label: int | None,
    utilization: float | None,
    age: int | None,
    past_due_30_59: int | None,
    debt_ratio: float | None,
    monthly_income: float | None,
    open_lines: int | None,
    past_due_90: int | None,
    real_estate: int | None,
    past_due_60_89: int | None,
    dependents: int | None,
) -> tuple[object, ...]:
    return (
        row_id,
        label,
        utilization,
        age,
        past_due_30_59,
        debt_ratio,
        monthly_income,
        open_lines,
        past_due_90,
        real_estate,
        past_due_60_89,
        dependents,
    )


def test_model_feature_columns_are_fixed_and_exclude_id_and_label():
    assert MODEL_FEATURE_COLUMNS == EXPECTED_FEATURE_COLUMNS
    assert len(MODEL_FEATURE_COLUMNS) == 14
    assert ID_COLUMN not in MODEL_FEATURE_COLUMNS
    assert LABEL_COLUMN not in MODEL_FEATURE_COLUMNS
    assert IMPUTED_FEATURE_COLUMNS == tuple(
        f"{column}__imputed" for column in MODEL_FEATURE_COLUMNS
    )


def test_feature_stages_have_fixed_order_and_boundaries(spark):
    config = _model_config()
    stages = build_feature_stages(config)

    assert [type(stage) for stage in stages] == [
        SQLTransformer,
        SQLTransformer,
        Imputer,
        VectorAssembler,
        StandardScaler,
    ]
    assert stages[0].getStatement() == build_cleaning_sql()
    assert stages[1].getStatement() == build_feature_sql(config)

    imputer = stages[2]
    assert imputer.getStrategy() == "median"
    assert imputer.getInputCols() == list(MODEL_FEATURE_COLUMNS)
    assert imputer.getOutputCols() == list(IMPUTED_FEATURE_COLUMNS)

    assembler = stages[3]
    assert assembler.getInputCols() == list(IMPUTED_FEATURE_COLUMNS)
    assert assembler.getOutputCol() == FEATURES_COLUMN
    assert assembler.getHandleInvalid() == "error"
    assert ID_COLUMN not in assembler.getInputCols()
    assert LABEL_COLUMN not in assembler.getInputCols()

    scaler = stages[4]
    assert scaler.getInputCol() == FEATURES_COLUMN
    assert scaler.getOutputCol() == SCALED_FEATURES_COLUMN
    assert scaler.getWithMean() is True
    assert scaler.getWithStd() is True


def test_feature_sql_applies_truncation_derivations_and_keeps_identity_columns(spark):
    rows = [
        _raw_row(1, 1, 2.5, 35, 1, 7000.0, 1000.0, 5, 0, 1, 2, 1),
        _raw_row(2, 0, 0.5, 40, 0, 100.0, None, 3, 0, 0, 0, None),
        _raw_row(3, 0, 0.25, 45, 0, 250.0, 800.0, 2, 0, 1, 0, -1),
    ]
    raw = spark.createDataFrame(rows, schema=RAW_CSV_SCHEMA)
    config = _model_config()
    cleaned = SQLTransformer(statement=build_cleaning_sql()).transform(raw)
    featured = SQLTransformer(statement=build_feature_sql(config)).transform(cleaned)
    by_id = {row[ID_COLUMN]: row for row in featured.collect()}

    first = by_id[1]
    assert first[ID_COLUMN] == 1
    assert first[LABEL_COLUMN] == 1
    assert first["revolving_utilization_capped"] == pytest.approx(1.3836)
    assert first["debt_ratio_capped"] == pytest.approx(6178.0)
    assert first["monthly_income_log"] == pytest.approx(math.log1p(1000.0))
    assert first["total_past_due"] == pytest.approx(3.0)
    assert first["income_per_person"] == pytest.approx(500.0)
    assert first["has_income"] == pytest.approx(1.0)
    assert first["has_dependents"] == pytest.approx(1.0)

    second = by_id[2]
    assert second["monthly_income_log"] is None
    assert second["income_per_person"] is None
    assert second["has_income"] == pytest.approx(0.0)
    assert second["has_dependents"] == pytest.approx(0.0)
    assert second["total_past_due"] == pytest.approx(0.0)

    third = by_id[3]
    assert third["income_per_person"] is None
    assert third["has_dependents"] == pytest.approx(0.0)


def test_cleaning_stage_drops_split_and_temporary_columns(spark):
    raw = spark.createDataFrame(
        [_raw_row(1, 1, 0.2, 35, 0, 100.0, 1000.0, 2, 0, 0, 0, 0)],
        schema=RAW_CSV_SCHEMA,
    ).withColumn("dataset_split", F.lit("train")).withColumn(
        "class_weight", F.lit(1.0)
    )

    transformed = SQLTransformer(statement=build_cleaning_sql()).transform(raw)

    assert ID_COLUMN in transformed.columns
    assert LABEL_COLUMN in transformed.columns
    assert "dataset_split" not in transformed.columns
    assert "class_weight" not in transformed.columns


def test_feature_pipeline_imputes_using_training_medians(spark):
    train_rows = [
        _raw_row(1, 0, 0.2, 30, 0, 100.0, 1000.0, 2, 0, 0, 0, 0),
        _raw_row(2, 1, 0.8, 40, 1, 500.0, 2000.0, 3, 1, 1, 0, 2),
        _raw_row(3, 0, 1.2, 50, 0, 2000.0, 3000.0, 4, 0, 1, 1, 1),
        _raw_row(4, 1, None, 60, 2, 6000.0, None, 5, 0, 2, 0, None),
        _raw_row(5, 0, 0.6, None, 0, None, 4000.0, None, 1, 0, 2, 3),
        _raw_row(6, 1, 1.4, 70, None, 8000.0, 1500.0, 6, None, None, None, None),
    ]
    validation_rows = [
        _raw_row(101, 1, None, None, None, None, None, None, None, None, None, None),
        _raw_row(102, 0, 0.5, 80, 0, 500.0, 1200.0, 2, 0, 0, 0, 1),
        _raw_row(103, 1, 0.7, 100, 1, 700.0, 1800.0, 3, 0, 1, 0, 2),
    ]
    train = spark.createDataFrame(train_rows, schema=RAW_CSV_SCHEMA)
    validation = spark.createDataFrame(validation_rows, schema=RAW_CSV_SCHEMA)

    fitted = Pipeline(stages=build_feature_stages(_model_config())).fit(train)
    transformed = fitted.transform(validation)
    all_null_row = transformed.filter(F.col(ID_COLUMN) == 101).collect()[0]

    assert all_null_row[ID_COLUMN] == 101
    assert all_null_row[LABEL_COLUMN] == 1
    assert all_null_row["age__imputed"] == pytest.approx(50.0)
    assert all_null_row["revolving_utilization_capped__imputed"] == pytest.approx(0.8)
    assert len(all_null_row[FEATURES_COLUMN]) == 14
    assert len(all_null_row[SCALED_FEATURES_COLUMN]) == 14
    assert all(
        value is not None and math.isfinite(float(value))
        for value in all_null_row[FEATURES_COLUMN]
    )
    assert all(
        value is not None and math.isfinite(float(value))
        for value in all_null_row[SCALED_FEATURES_COLUMN]
    )

    for row in transformed.collect():
        assert len(row[FEATURES_COLUMN]) == 14
        assert len(row[SCALED_FEATURES_COLUMN]) == 14
        assert all(math.isfinite(float(value)) for value in row[FEATURES_COLUMN])
        assert all(math.isfinite(float(value)) for value in row[SCALED_FEATURES_COLUMN])
