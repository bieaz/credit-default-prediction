"""Read-only quality profiling for raw credit data."""

from __future__ import annotations

from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.schemas import (
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_COLUMNS,
)

PAST_DUE_COLUMNS = (
    "NumberOfTime30-59DaysPastDueNotWorse",
    "NumberOfTimes90DaysLate",
    "NumberOfTime60-89DaysPastDueNotWorse",
)
SPECIAL_PAST_DUE_CODES = [96, 98]
MIN_VALID_AGE = 18
MAX_VALID_AGE = 100


@dataclass(frozen=True)
class DataQualityReport:
    row_count: int
    distinct_row_id_count: int
    duplicate_row_count: int
    null_counts: dict[str, int]
    label_counts: dict[str, int]
    invalid_label_count: int
    age_out_of_range_count: int
    nonpositive_monthly_income_count: int
    negative_revolving_utilization_count: int
    special_past_due_code_count: int

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


def _scalar_count(value: object) -> int:
    return int(value or 0)


def profile_dataframe(df: DataFrame) -> DataQualityReport:
    """Return descriptive quality counts while leaving the input unchanged."""
    null_columns = [
        F.sum(F.col(column).isNull().cast("long")).alias(f"null__{column}")
        for column in RAW_COLUMNS
    ]
    special_code_condition = F.lit(False)
    for column in PAST_DUE_COLUMNS:
        special_code_condition = special_code_condition | F.col(column).isin(
            SPECIAL_PAST_DUE_CODES
        )

    stats = df.agg(
        F.count(F.lit(1)).alias("row_count"),
        F.countDistinct(ID_COLUMN).alias("distinct_row_id_count"),
        F.sum(
            (F.col(LABEL_COLUMN).isNotNull() & ~F.col(LABEL_COLUMN).isin(0, 1)).cast(
                "long"
            )
        ).alias("invalid_label_count"),
        F.sum(
            (
                F.col("age").isNotNull()
                & (
                    (F.col("age") < MIN_VALID_AGE)
                    | (F.col("age") > MAX_VALID_AGE)
                )
            ).cast("long")
        ).alias("age_out_of_range_count"),
        F.sum(
            (
                F.col("MonthlyIncome").isNotNull()
                & (F.col("MonthlyIncome") <= 0)
            ).cast("long")
        ).alias("nonpositive_monthly_income_count"),
        F.sum(
            (
                F.col("RevolvingUtilizationOfUnsecuredLines").isNotNull()
                & (F.col("RevolvingUtilizationOfUnsecuredLines") < 0)
            ).cast("long")
        ).alias("negative_revolving_utilization_count"),
        F.sum(special_code_condition.cast("long")).alias(
            "special_past_due_code_count"
        ),
        *null_columns,
    ).first()

    duplicate_row_count = _scalar_count(
        df.drop(ID_COLUMN)
        .groupBy(*[column for column in RAW_COLUMNS if column != ID_COLUMN])
        .count()
        .filter(F.col("count") > 1)
        .agg(F.sum(F.col("count") - 1).alias("duplicate_row_count"))
        .first()["duplicate_row_count"]
    )
    label_counts = {
        str(row[LABEL_COLUMN]): int(row["count"])
        for row in (
            df.filter(F.col(LABEL_COLUMN).isNotNull())
            .groupBy(LABEL_COLUMN)
            .count()
            .orderBy(LABEL_COLUMN)
            .collect()
        )
    }

    return DataQualityReport(
        row_count=_scalar_count(stats["row_count"]),
        distinct_row_id_count=_scalar_count(stats["distinct_row_id_count"]),
        duplicate_row_count=duplicate_row_count,
        null_counts={
            column: _scalar_count(stats[f"null__{column}"])
            for column in RAW_COLUMNS
        },
        label_counts=label_counts,
        invalid_label_count=_scalar_count(stats["invalid_label_count"]),
        age_out_of_range_count=_scalar_count(stats["age_out_of_range_count"]),
        nonpositive_monthly_income_count=_scalar_count(
            stats["nonpositive_monthly_income_count"]
        ),
        negative_revolving_utilization_count=_scalar_count(
            stats["negative_revolving_utilization_count"]
        ),
        special_past_due_code_count=_scalar_count(
            stats["special_past_due_code_count"]
        ),
    )
