from __future__ import annotations

import pytest
from pyspark.ml.feature import SQLTransformer
from pyspark.sql import DataFrame, SparkSession

from credit_default.cleaning import (
    AGE_OUT_OF_RANGE_COLUMN,
    CLEANING_FLAG_COLUMNS,
    INVALID_MONTHLY_INCOME_COLUMN,
    INVALID_REVOLVING_UTILIZATION_COLUMN,
    SPECIAL_PAST_DUE_COLUMN,
    build_cleaning_sql,
    clean_applications,
    summarize_cleaning,
)
from credit_default.schemas import LABEL_COLUMN, RAW_COLUMNS, RAW_CSV_SCHEMA


def _values(row_id: int = 1, label: int | None = 0, **overrides: object) -> dict[str, object]:
    values: dict[str, object] = {
        "row_id": row_id,
        LABEL_COLUMN: label,
        "RevolvingUtilizationOfUnsecuredLines": 0.5,
        "age": 40,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 1000.0,
        "MonthlyIncome": 5000.0,
        "NumberOfOpenCreditLinesAndLoans": 5,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    }
    values.update(overrides)
    return values


def _frame(spark: SparkSession, rows: list[dict[str, object]]) -> DataFrame:
    tuples = [tuple(row[column] for column in RAW_COLUMNS) for row in rows]
    return spark.createDataFrame(tuples, schema=RAW_CSV_SCHEMA)


@pytest.fixture
def raw_frame(spark: SparkSession) -> DataFrame:
    return _frame(
        spark,
        [
            _values(row_id=1),
            _values(
                row_id=2,
                age=17,
                MonthlyIncome=0.0,
                RevolvingUtilizationOfUnsecuredLines=-0.25,
                **{"NumberOfTimes90DaysLate": 96},
            ),
            _values(row_id=3, label=None, MonthlyIncome=None),
        ],
    )


def test_build_cleaning_sql_is_sqltransformer_compatible(
    spark: SparkSession, raw_frame: DataFrame
) -> None:
    sql = build_cleaning_sql()

    assert "FROM __THIS__" in sql
    transformed = SQLTransformer(statement=sql).transform(raw_frame)
    assert transformed.columns == [*RAW_COLUMNS, *CLEANING_FLAG_COLUMNS]


def test_clean_applications_deduplicates_without_using_row_id(spark: SparkSession) -> None:
    duplicate = _values(row_id=20)
    original = _values(row_id=10)
    cleaned = clean_applications(_frame(spark, [duplicate, original]), require_label=True)

    assert cleaned.count() == 1
    assert cleaned.first()["row_id"] == 10


def test_clean_applications_maps_invalid_values_and_preserves_extremes(
    spark: SparkSession,
) -> None:
    row = _frame(
        spark,
        [
            _values(
                row_id=1,
                age=17,
                MonthlyIncome=0.0,
                RevolvingUtilizationOfUnsecuredLines=-0.1,
                DebtRatio=1000.0,
                **{
                    "NumberOfTime30-59DaysPastDueNotWorse": 96,
                    "NumberOfTimes90DaysLate": 98,
                    "NumberOfTime60-89DaysPastDueNotWorse": 96,
                },
            )
        ],
    )
    cleaned_row = clean_applications(row, require_label=True).first()

    assert cleaned_row[AGE_OUT_OF_RANGE_COLUMN] is True
    assert cleaned_row[INVALID_MONTHLY_INCOME_COLUMN] is True
    assert cleaned_row["MonthlyIncome"] is None
    assert cleaned_row[INVALID_REVOLVING_UTILIZATION_COLUMN] is True
    assert cleaned_row["RevolvingUtilizationOfUnsecuredLines"] is None
    assert cleaned_row[SPECIAL_PAST_DUE_COLUMN] is True
    assert cleaned_row["NumberOfTime30-59DaysPastDueNotWorse"] is None
    assert cleaned_row["NumberOfTimes90DaysLate"] is None
    assert cleaned_row["NumberOfTime60-89DaysPastDueNotWorse"] is None
    assert cleaned_row["DebtRatio"] == 1000.0


def test_clean_applications_does_not_flag_missing_income_or_legal_extremes(
    spark: SparkSession,
) -> None:
    row = _frame(
        spark,
        [
            _values(
                MonthlyIncome=None,
                RevolvingUtilizationOfUnsecuredLines=2.5,
                DebtRatio=2500.0,
            )
        ],
    )
    cleaned_row = clean_applications(row, require_label=True).first()

    assert cleaned_row[INVALID_MONTHLY_INCOME_COLUMN] is False
    assert cleaned_row[INVALID_REVOLVING_UTILIZATION_COLUMN] is False
    assert cleaned_row[SPECIAL_PAST_DUE_COLUMN] is False
    assert cleaned_row["MonthlyIncome"] is None
    assert cleaned_row["RevolvingUtilizationOfUnsecuredLines"] == 2.5
    assert cleaned_row["DebtRatio"] == 2500.0


@pytest.mark.parametrize(
    ("label", "require_label"),
    [(None, True), (2, True), (2, False)],
)
def test_clean_applications_rejects_invalid_labels(
    spark: SparkSession, label: int | None, require_label: bool
) -> None:
    frame = _frame(spark, [_values(label=label)])

    with pytest.raises(ValueError, match=LABEL_COLUMN):
        clean_applications(frame, require_label=require_label)


def test_clean_applications_allows_missing_labels_when_not_required(
    spark: SparkSession,
) -> None:
    frame = _frame(spark, [_values(label=None), _values(row_id=2, label=0)])

    cleaned = clean_applications(frame, require_label=False)

    assert cleaned.count() == 2


def test_summarize_cleaning_returns_fixed_keys_and_counts(spark: SparkSession) -> None:
    raw = _frame(
        spark,
        [
            _values(row_id=1),
            _values(row_id=2),
            _values(
                row_id=3,
                label=1,
                age=17,
                MonthlyIncome=-1.0,
                RevolvingUtilizationOfUnsecuredLines=-0.5,
                **{"NumberOfTime30-59DaysPastDueNotWorse": 96},
            ),
            _values(row_id=4, MonthlyIncome=None, RevolvingUtilizationOfUnsecuredLines=2.5),
        ],
    )
    cleaned = clean_applications(raw, require_label=True)

    summary = summarize_cleaning(raw, cleaned)

    assert set(summary) == {
        "raw_row_count",
        "cleaned_row_count",
        "removed_duplicate_count",
        "age_out_of_range_count",
        "invalid_monthly_income_count",
        "invalid_revolving_utilization_count",
        "special_past_due_code_row_count",
        "label_counts",
        "cleaned_null_counts",
    }
    assert summary["raw_row_count"] == 4
    assert summary["cleaned_row_count"] == 3
    assert summary["removed_duplicate_count"] == 1
    assert summary["age_out_of_range_count"] == 1
    assert summary["invalid_monthly_income_count"] == 1
    assert summary["invalid_revolving_utilization_count"] == 1
    assert summary["special_past_due_code_row_count"] == 1
    assert summary["label_counts"] == {"0": 2, "1": 1}
    assert set(summary["cleaned_null_counts"]) == set(RAW_COLUMNS)
    assert summary["cleaned_null_counts"]["MonthlyIncome"] == 2
    assert summary["cleaned_null_counts"]["NumberOfTime30-59DaysPastDueNotWorse"] == 1
