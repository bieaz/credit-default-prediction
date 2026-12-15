from __future__ import annotations

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

from credit_default.cleaning import (
    AGE_OUT_OF_RANGE_COLUMN,
    INVALID_MONTHLY_INCOME_COLUMN,
    INVALID_REVOLVING_UTILIZATION_COLUMN,
    SPECIAL_PAST_DUE_COLUMN,
)
from credit_default.eda import EDA_TABLE_NAMES, build_eda_tables
from credit_default.schemas import LABEL_COLUMN, RAW_COLUMNS, RAW_CSV_SCHEMA
from credit_default.splitting import SPLIT_COLUMN

EDA_SCHEMA = StructType(
    [
        *RAW_CSV_SCHEMA.fields,
        StructField(AGE_OUT_OF_RANGE_COLUMN, BooleanType(), False),
        StructField(INVALID_MONTHLY_INCOME_COLUMN, BooleanType(), False),
        StructField(INVALID_REVOLVING_UTILIZATION_COLUMN, BooleanType(), False),
        StructField(SPECIAL_PAST_DUE_COLUMN, BooleanType(), False),
        StructField(SPLIT_COLUMN, StringType(), False),
    ]
)
RATE_COLUMNS = [
    "bucket_order",
    "bucket",
    "row_count",
    "default_count",
    "default_rate",
]
EXPECTED_BUCKETS = {
    "default_rate_by_utilization": [
        "negative_invalid",
        "missing",
        "zero",
        "(0, 0.3)",
        "[0.3, 0.6)",
        "[0.6, 0.9)",
        "[0.9, 1.0]",
        "> 1.0",
    ],
    "default_rate_by_age": [
        "<18",
        "18-25",
        "26-35",
        "36-45",
        "46-55",
        "56-65",
        "66-100",
        ">100",
        "missing",
    ],
    "default_rate_by_delinquency": [
        "special_code",
        "all_missing",
        "none",
        "1",
        "2-3",
        "4+",
    ],
    "missing_income_analysis": ["nonpositive", "missing", "valid"],
}


def _values(
    row_id: int,
    label: int,
    *,
    utilization: float | None = 0.2,
    age: int | None = 40,
    past_due: int | None = 0,
    income: float | None = 5000.0,
    age_invalid: bool = False,
    income_invalid: bool = False,
    utilization_invalid: bool = False,
    special_past_due: bool = False,
    split: str = "train",
    past_due_by_column: dict[str, int | None] | None = None,
) -> dict[str, object]:
    values = {
        "row_id": row_id,
        LABEL_COLUMN: label,
        "RevolvingUtilizationOfUnsecuredLines": utilization,
        "age": age,
        "NumberOfTime30-59DaysPastDueNotWorse": past_due,
        "DebtRatio": 1000.0,
        "MonthlyIncome": income,
        "NumberOfOpenCreditLinesAndLoans": 5,
        "NumberOfTimes90DaysLate": past_due,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": past_due,
        "NumberOfDependents": 1,
        AGE_OUT_OF_RANGE_COLUMN: age_invalid,
        INVALID_MONTHLY_INCOME_COLUMN: income_invalid,
        INVALID_REVOLVING_UTILIZATION_COLUMN: utilization_invalid,
        SPECIAL_PAST_DUE_COLUMN: special_past_due,
        SPLIT_COLUMN: split,
    }
    if past_due_by_column is not None:
        values.update(past_due_by_column)
    return values


def _frame(spark: SparkSession, rows: list[dict[str, object]]) -> DataFrame:
    columns = [*RAW_COLUMNS, *EDA_SCHEMA.fieldNames()[len(RAW_COLUMNS) :]]
    return spark.createDataFrame(
        [tuple(row[column] for column in columns) for row in rows],
        schema=EDA_SCHEMA,
    )


@pytest.fixture(scope="module")
def assigned_eda_frame(spark: SparkSession) -> DataFrame:
    return _frame(
        spark,
        [
            _values(
                1,
                0,
                utilization=None,
                age=17,
                age_invalid=True,
                utilization_invalid=True,
            ),
            _values(2, 1, utilization=None, age=18, past_due=None, income=None),
            _values(3, 0, utilization=0.0, age=25),
            _values(
                4,
                1,
                utilization=0.1,
                age=26,
                past_due=0,
                past_due_by_column={"NumberOfTime30-59DaysPastDueNotWorse": 1},
            ),
            _values(
                5,
                0,
                utilization=0.3,
                age=35,
                past_due=0,
                past_due_by_column={"NumberOfTime30-59DaysPastDueNotWorse": 2},
            ),
            _values(
                6,
                1,
                utilization=0.6,
                age=36,
                past_due=0,
                past_due_by_column={"NumberOfTime30-59DaysPastDueNotWorse": 4},
            ),
            _values(7, 0, utilization=1.0, age=45),
            _values(8, 1, utilization=1.1, age=46),
            _values(9, 0, utilization=0.2, age=55),
            _values(
                10,
                1,
                utilization=0.2,
                age=56,
                income=-1.0,
                income_invalid=True,
            ),
            _values(11, 0, utilization=0.2, age=65),
            _values(12, 1, utilization=0.2, age=66),
            _values(13, 0, utilization=0.2, age=100),
            _values(14, 1, utilization=0.2, age=101, age_invalid=True),
            _values(
                15,
                0,
                utilization=0.2,
                age=None,
                past_due=None,
                special_past_due=True,
            ),
            _values(101, 1, utilization=0.0, age=25, split="validation"),
            _values(102, 1, utilization=0.1, age=26, split="test"),
        ],
    )


@pytest.fixture(scope="module")
def eda_tables(spark: SparkSession, assigned_eda_frame: DataFrame) -> dict[str, DataFrame]:
    return build_eda_tables(assigned_eda_frame)


def test_eda_table_names_are_fixed() -> None:
    assert EDA_TABLE_NAMES == {
        "column_profile": "eda_column_profile",
        "default_rate_by_utilization": "eda_default_rate_by_utilization",
        "default_rate_by_age": "eda_default_rate_by_age",
        "default_rate_by_delinquency": "eda_default_rate_by_delinquency",
        "missing_income_analysis": "eda_missing_income_analysis",
    }


def test_build_eda_tables_uses_train_split_only(eda_tables: dict[str, DataFrame]) -> None:
    for key in EXPECTED_BUCKETS:
        summary = eda_tables[key].agg(
            F.sum("row_count").alias("rows"),
            F.sum("default_count").alias("defaults"),
        ).first()
        assert summary["rows"] == 15
        assert summary["defaults"] == 7


def test_fixed_buckets_are_complete_and_ordered(eda_tables: dict[str, DataFrame]) -> None:
    for key, expected_buckets in EXPECTED_BUCKETS.items():
        rows = eda_tables[key].orderBy("bucket_order").collect()
        assert eda_tables[key].columns == RATE_COLUMNS
        assert [row["bucket"] for row in rows] == expected_buckets
        assert [row["bucket_order"] for row in rows] == list(range(len(expected_buckets)))


def test_default_rates_are_rounded_from_label_one_counts(
    eda_tables: dict[str, DataFrame],
) -> None:
    row = (
        eda_tables["default_rate_by_utilization"]
        .filter(F.col("bucket") == "(0, 0.3)")
        .first()
    )
    assert (row["row_count"], row["default_count"], row["default_rate"]) == (8, 4, 0.5)

    missing_income = (
        eda_tables["missing_income_analysis"]
        .filter(F.col("bucket") == "missing")
        .first()
    )
    assert (
        missing_income["row_count"],
        missing_income["default_count"],
        missing_income["default_rate"],
    ) == (1, 1, 1.0)


def test_delinquency_uses_cleaning_flags_and_fixed_precedence(
    eda_tables: dict[str, DataFrame],
) -> None:
    rows = {
        row["bucket"]: row
        for row in eda_tables["default_rate_by_delinquency"].collect()
    }
    assert (rows["special_code"]["row_count"], rows["special_code"]["default_rate"]) == (
        1,
        0.0,
    )
    assert (rows["all_missing"]["row_count"], rows["all_missing"]["default_rate"]) == (
        1,
        1.0,
    )
    assert (rows["none"]["row_count"], rows["none"]["default_count"]) == (10, 4)
    assert (rows["1"]["row_count"], rows["1"]["default_count"]) == (1, 1)
    assert (rows["2-3"]["row_count"], rows["2-3"]["default_count"]) == (1, 0)
    assert (rows["4+"]["row_count"], rows["4+"]["default_count"]) == (1, 1)


def test_column_profile_has_one_row_per_raw_column(
    eda_tables: dict[str, DataFrame],
) -> None:
    profile = eda_tables["column_profile"]
    assert profile.columns == [
        "column_name",
        "data_type",
        "null_count",
        "null_rate",
        "distinct_count",
        "min_value",
        "max_value",
    ]
    rows = {row["column_name"]: row for row in profile.collect()}
    assert set(rows) == set(RAW_COLUMNS)
    income = rows["MonthlyIncome"]
    assert income["data_type"] == "double"
    assert income["null_count"] == 1
    assert income["null_rate"] == pytest.approx(0.06666667)
    assert income["distinct_count"] == 2


def test_empty_bucket_rate_is_null(spark: SparkSession) -> None:
    one_row = _frame(
        spark,
        [_values(1, 1, utilization=0.2, age=40)],
    )
    table = build_eda_tables(one_row)["default_rate_by_utilization"]
    empty = table.filter(F.col("bucket") == "> 1.0").first()
    assert empty["row_count"] == 0
    assert empty["default_rate"] is None


def test_build_eda_tables_requires_dataset_split(spark: SparkSession) -> None:
    frame = _frame(spark, [_values(1, 0)]).drop(SPLIT_COLUMN)

    with pytest.raises(ValueError, match=SPLIT_COLUMN):
        build_eda_tables(frame)
