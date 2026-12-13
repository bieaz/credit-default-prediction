from math import isclose

from pyspark.sql import functions as F

from credit_default.config import SplitConfig
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_CSV_SCHEMA,
)
from credit_default.splitting import (
    SPLIT_COLUMN,
    assign_dataset_split,
    split_dataframe,
)


SPLIT_CONFIG = SplitConfig(
    seed=42,
    train_ratio=0.70,
    validation_ratio=0.15,
    test_ratio=0.15,
)


def _sample_frame(spark, row_count: int = 4000):
    return spark.range(1, row_count + 1).select(
        F.col("id").cast("int").alias(ID_COLUMN),
        (F.col("id") % 10 == 0).cast("int").alias(LABEL_COLUMN),
        F.lit(0.2).cast("double").alias("RevolvingUtilizationOfUnsecuredLines"),
        F.lit(45).cast("int").alias("age"),
        F.lit(0).cast("int").alias("NumberOfTime30-59DaysPastDueNotWorse"),
        F.lit(0.3).cast("double").alias("DebtRatio"),
        F.lit(5000.0).cast("double").alias("MonthlyIncome"),
        F.lit(8).cast("int").alias("NumberOfOpenCreditLinesAndLoans"),
        F.lit(0).cast("int").alias("NumberOfTimes90DaysLate"),
        F.lit(1).cast("int").alias("NumberRealEstateLoansOrLines"),
        F.lit(0).cast("int").alias("NumberOfTime60-89DaysPastDueNotWorse"),
        F.lit(2).cast("int").alias("NumberOfDependents"),
    ).select(*[field.name for field in RAW_CSV_SCHEMA.fields])


def _mapping(frame):
    return [
        (row[ID_COLUMN], row[SPLIT_COLUMN])
        for row in frame.select(ID_COLUMN, SPLIT_COLUMN).orderBy(ID_COLUMN).collect()
    ]


def test_same_seed_reproduces_identical_row_to_split_mapping(spark):
    frame = _sample_frame(spark)
    first = assign_dataset_split(frame, SPLIT_CONFIG)
    second = assign_dataset_split(frame, SPLIT_CONFIG)

    assert _mapping(first) == _mapping(second)


def test_splits_are_mutually_exclusive_and_cover_every_row(spark):
    frame = _sample_frame(spark)
    frames = split_dataframe(frame, SPLIT_CONFIG)
    expected_ids = {
        row[ID_COLUMN] for row in frame.select(ID_COLUMN).collect()
    }
    split_ids = {
        "train": {row[ID_COLUMN] for row in frames.train.select(ID_COLUMN).collect()},
        "validation": {
            row[ID_COLUMN] for row in frames.validation.select(ID_COLUMN).collect()
        },
        "test": {row[ID_COLUMN] for row in frames.test.select(ID_COLUMN).collect()},
    }

    assert split_ids["train"].isdisjoint(split_ids["validation"])
    assert split_ids["train"].isdisjoint(split_ids["test"])
    assert split_ids["validation"].isdisjoint(split_ids["test"])
    assert split_ids["train"] | split_ids["validation"] | split_ids["test"] == expected_ids


def test_split_ratios_are_near_configured_70_15_15(spark):
    frame = _sample_frame(spark)
    frames = split_dataframe(frame, SPLIT_CONFIG)
    total = frame.count()

    actual = {
        "train": frames.train.count() / total,
        "validation": frames.validation.count() / total,
        "test": frames.test.count() / total,
    }

    assert isclose(actual["train"], 0.70, abs_tol=0.01)
    assert isclose(actual["validation"], 0.15, abs_tol=0.01)
    assert isclose(actual["test"], 0.15, abs_tol=0.01)


def test_changing_seed_changes_at_least_one_assignment(spark):
    frame = _sample_frame(spark, row_count=1000)
    changed_config = SplitConfig(
        seed=7,
        train_ratio=0.70,
        validation_ratio=0.15,
        test_ratio=0.15,
    )

    first = _mapping(assign_dataset_split(frame, SPLIT_CONFIG))
    second = _mapping(assign_dataset_split(frame, changed_config))

    assert first != second


def test_label_and_row_id_are_not_model_features():
    assert ID_COLUMN not in FEATURE_COLUMNS
    assert LABEL_COLUMN not in FEATURE_COLUMNS
