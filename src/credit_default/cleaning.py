"""Shared row-level cleaning rules and batch duplicate handling."""

from __future__ import annotations

from pyspark.ml.feature import SQLTransformer
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from credit_default.quality import (
    MAX_VALID_AGE,
    MIN_VALID_AGE,
    PAST_DUE_COLUMNS,
    SPECIAL_PAST_DUE_CODES,
)
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_COLUMNS

AGE_OUT_OF_RANGE_COLUMN = "age_out_of_range"
INVALID_MONTHLY_INCOME_COLUMN = "invalid_monthly_income"
INVALID_REVOLVING_UTILIZATION_COLUMN = "invalid_revolving_utilization"
SPECIAL_PAST_DUE_COLUMN = "has_special_past_due_code"
CLEANING_FLAG_COLUMNS = (
    AGE_OUT_OF_RANGE_COLUMN,
    INVALID_MONTHLY_INCOME_COLUMN,
    INVALID_REVOLVING_UTILIZATION_COLUMN,
    SPECIAL_PAST_DUE_COLUMN,
)


def _quoted(column: str) -> str:
    return f"`{column}`"


def build_cleaning_sql() -> str:
    """Build the row-level rules shared by batch and future streaming jobs."""
    transformed_expressions = {
        "MonthlyIncome": (
            "CASE WHEN `MonthlyIncome` IS NOT NULL AND `MonthlyIncome` <= 0 "
            "THEN CAST(NULL AS DOUBLE) ELSE `MonthlyIncome` END"
        ),
        "RevolvingUtilizationOfUnsecuredLines": (
            "CASE WHEN `RevolvingUtilizationOfUnsecuredLines` IS NOT NULL "
            "AND `RevolvingUtilizationOfUnsecuredLines` < 0 "
            "THEN CAST(NULL AS DOUBLE) "
            "ELSE `RevolvingUtilizationOfUnsecuredLines` END"
        ),
    }
    for column in PAST_DUE_COLUMNS:
        codes = ", ".join(str(code) for code in SPECIAL_PAST_DUE_CODES)
        transformed_expressions[column] = (
            f"CASE WHEN `{column}` IN ({codes}) "
            f"THEN CAST(NULL AS INT) ELSE `{column}` END"
        )

    projected_columns = [
        f"{transformed_expressions.get(column, _quoted(column))} "
        f"AS {_quoted(column)}"
        for column in RAW_COLUMNS
    ]

    special_code_condition = " OR ".join(
        f"`{column}` IN ({', '.join(str(code) for code in SPECIAL_PAST_DUE_CODES)})"
        for column in PAST_DUE_COLUMNS
    )
    flag_expressions = [
        (
            f"CASE WHEN `age` < {MIN_VALID_AGE} OR `age` > {MAX_VALID_AGE} "
            f"THEN true ELSE false END AS {_quoted(AGE_OUT_OF_RANGE_COLUMN)}"
        ),
        (
            "CASE WHEN `MonthlyIncome` IS NOT NULL AND `MonthlyIncome` <= 0 "
            f"THEN true ELSE false END AS {_quoted(INVALID_MONTHLY_INCOME_COLUMN)}"
        ),
        (
            "CASE WHEN `RevolvingUtilizationOfUnsecuredLines` IS NOT NULL "
            "AND `RevolvingUtilizationOfUnsecuredLines` < 0 "
            f"THEN true ELSE false END AS {_quoted(INVALID_REVOLVING_UTILIZATION_COLUMN)}"
        ),
        (
            f"CASE WHEN {special_code_condition} "
            f"THEN true ELSE false END AS {_quoted(SPECIAL_PAST_DUE_COLUMN)}"
        ),
    ]

    return "SELECT\n  " + ",\n  ".join([*projected_columns, *flag_expressions]) + "\nFROM __THIS__"


def clean_applications(df: DataFrame, *, require_label: bool) -> DataFrame:
    """Validate labels, remove exact business duplicates, and clean rows."""
    invalid_label = ~F.col(LABEL_COLUMN).isin(0, 1)
    if require_label:
        invalid_label = F.col(LABEL_COLUMN).isNull() | invalid_label
    if df.filter(invalid_label).limit(1).count() > 0:
        requirement = "non-null values" if require_label else "values"
        raise ValueError(
            f"{LABEL_COLUMN} must contain only {requirement} 0 or 1"
        )

    business_columns = [column for column in RAW_COLUMNS if column != ID_COLUMN]
    duplicate_window = Window.partitionBy(*business_columns).orderBy(
        F.col(ID_COLUMN).asc()
    )
    deduplicated = (
        df.withColumn("_duplicate_rank", F.row_number().over(duplicate_window))
        .filter(F.col("_duplicate_rank") == 1)
        .drop("_duplicate_rank")
    )

    return SQLTransformer(statement=build_cleaning_sql()).transform(deduplicated)


def _scalar_count(value: object) -> int:
    return int(value or 0)


def summarize_cleaning(raw_df: DataFrame, cleaned_df: DataFrame) -> dict[str, object]:
    """Return fixed-shape row, flag, label, and null counts for evidence."""
    flag_columns = [
        F.sum(F.col(column).cast("long")).alias(f"flag__{column}")
        for column in CLEANING_FLAG_COLUMNS
    ]
    null_columns = [
        F.sum(F.col(column).isNull().cast("long")).alias(f"null__{column}")
        for column in RAW_COLUMNS
    ]
    cleaned_stats = cleaned_df.agg(
        F.count(F.lit(1)).alias("cleaned_row_count"),
        *flag_columns,
        *null_columns,
    ).first()

    label_counts = {"0": 0, "1": 0}
    for row in (
        cleaned_df.filter(F.col(LABEL_COLUMN).isNotNull())
        .groupBy(LABEL_COLUMN)
        .count()
        .collect()
    ):
        label_counts[str(row[LABEL_COLUMN])] = int(row["count"])

    raw_row_count = raw_df.count()
    cleaned_row_count = _scalar_count(cleaned_stats["cleaned_row_count"])
    return {
        "raw_row_count": raw_row_count,
        "cleaned_row_count": cleaned_row_count,
        "removed_duplicate_count": raw_row_count - cleaned_row_count,
        "age_out_of_range_count": _scalar_count(
            cleaned_stats[f"flag__{AGE_OUT_OF_RANGE_COLUMN}"]
        ),
        "invalid_monthly_income_count": _scalar_count(
            cleaned_stats[f"flag__{INVALID_MONTHLY_INCOME_COLUMN}"]
        ),
        "invalid_revolving_utilization_count": _scalar_count(
            cleaned_stats[f"flag__{INVALID_REVOLVING_UTILIZATION_COLUMN}"]
        ),
        "special_past_due_code_row_count": _scalar_count(
            cleaned_stats[f"flag__{SPECIAL_PAST_DUE_COLUMN}"]
        ),
        "label_counts": label_counts,
        "cleaned_null_counts": {
            column: _scalar_count(cleaned_stats[f"null__{column}"])
            for column in RAW_COLUMNS
        },
    }
