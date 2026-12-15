"""Train-only exploratory aggregations for cleaned credit applications."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from credit_default.cleaning import (
    INVALID_MONTHLY_INCOME_COLUMN,
    INVALID_REVOLVING_UTILIZATION_COLUMN,
    SPECIAL_PAST_DUE_COLUMN,
)
from credit_default.quality import PAST_DUE_COLUMNS
from credit_default.schemas import LABEL_COLUMN, RAW_COLUMNS
from credit_default.splitting import SPLIT_COLUMN

EDA_TABLE_NAMES = {
    "column_profile": "eda_column_profile",
    "default_rate_by_utilization": "eda_default_rate_by_utilization",
    "default_rate_by_age": "eda_default_rate_by_age",
    "default_rate_by_delinquency": "eda_default_rate_by_delinquency",
    "missing_income_analysis": "eda_missing_income_analysis",
}

RATE_COLUMNS = [
    "bucket_order",
    "bucket",
    "row_count",
    "default_count",
    "default_rate",
]

_RATE_SCHEMA = StructType(
    [
        StructField("bucket_order", IntegerType(), False),
        StructField("bucket", StringType(), False),
        StructField("row_count", LongType(), False),
        StructField("default_count", LongType(), False),
        StructField("default_rate", DoubleType(), True),
    ]
)
_PROFILE_SCHEMA = StructType(
    [
        StructField("column_name", StringType(), False),
        StructField("data_type", StringType(), False),
        StructField("null_count", LongType(), False),
        StructField("null_rate", DoubleType(), True),
        StructField("distinct_count", LongType(), False),
        StructField("min_value", StringType(), True),
        StructField("max_value", StringType(), True),
    ]
)


def _rate_table(
    train_df: DataFrame,
    bucket_rules: Sequence[tuple[str, object]],
) -> DataFrame:
    bucket_order = None
    for order in range(len(bucket_rules) - 1, -1, -1):
        bucket = bucket_rules[order][0]
        condition = bucket_rules[order][1]
        value = F.lit(order)
        bucket_order = (
            F.when(condition, value)
            if bucket_order is None
            else F.when(condition, value).otherwise(bucket_order)
        )

    classified = train_df.withColumn("_bucket_order", bucket_order)
    grouped = classified.groupBy("_bucket_order").agg(
        F.count(F.lit(1)).cast("long").alias("_row_count"),
        F.sum((F.col(LABEL_COLUMN) == 1).cast("long")).alias("_default_count"),
    )
    definitions = train_df.sparkSession.createDataFrame(
        [(order, bucket) for order, (bucket, _) in enumerate(bucket_rules)],
        schema=StructType(
            [
                StructField("_bucket_order", IntegerType(), False),
                StructField("bucket", StringType(), False),
            ]
        ),
    )
    joined = definitions.join(grouped, on="_bucket_order", how="left")
    row_count = F.coalesce(F.col("_row_count"), F.lit(0)).cast("long")
    default_count = F.coalesce(F.col("_default_count"), F.lit(0)).cast("long")
    default_rate = (
        F.when(
            row_count > 0,
            F.round(default_count.cast("double") / row_count, 8),
        )
        .otherwise(F.lit(None))
        .cast("double")
    )
    return joined.select(
        F.col("_bucket_order").cast("int").alias("bucket_order"),
        F.col("bucket"),
        row_count.alias("row_count"),
        default_count.alias("default_count"),
        default_rate.alias("default_rate"),
    ).orderBy("bucket_order")


def _utilization_table(train_df: DataFrame) -> DataFrame:
    column = "RevolvingUtilizationOfUnsecuredLines"
    value = F.col(column)
    rules = [
        ("negative_invalid", F.col(INVALID_REVOLVING_UTILIZATION_COLUMN)),
        ("missing", value.isNull()),
        ("zero", value == 0),
        ("(0, 0.3)", (value > 0) & (value < 0.3)),
        ("[0.3, 0.6)", (value >= 0.3) & (value < 0.6)),
        ("[0.6, 0.9)", (value >= 0.6) & (value < 0.9)),
        ("[0.9, 1.0]", (value >= 0.9) & (value <= 1.0)),
        ("> 1.0", value > 1.0),
    ]
    return _rate_table(train_df, rules)


def _age_table(train_df: DataFrame) -> DataFrame:
    value = F.col("age")
    rules = [
        ("<18", (value >= 0) & (value < 18)),
        ("18-25", value.between(18, 25)),
        ("26-35", value.between(26, 35)),
        ("36-45", value.between(36, 45)),
        ("46-55", value.between(46, 55)),
        ("56-65", value.between(56, 65)),
        ("66-100", value.between(66, 100)),
        (">100", value > 100),
        ("missing", value.isNull()),
    ]
    return _rate_table(train_df, rules)


def _delinquency_table(train_df: DataFrame) -> DataFrame:
    total = sum(F.coalesce(F.col(column), F.lit(0)) for column in PAST_DUE_COLUMNS)
    all_missing = F.lit(True)
    for column in PAST_DUE_COLUMNS:
        all_missing = all_missing & F.col(column).isNull()
    rules = [
        ("special_code", F.col(SPECIAL_PAST_DUE_COLUMN)),
        ("all_missing", all_missing),
        ("none", total == 0),
        ("1", total == 1),
        ("2-3", total.between(2, 3)),
        ("4+", total >= 4),
    ]
    return _rate_table(train_df, rules)


def _income_table(train_df: DataFrame) -> DataFrame:
    value = F.col("MonthlyIncome")
    rules = [
        ("nonpositive", F.col(INVALID_MONTHLY_INCOME_COLUMN)),
        ("missing", value.isNull()),
        ("valid", value.isNotNull()),
    ]
    return _rate_table(train_df, rules)


def _column_profile(train_df: DataFrame) -> DataFrame:
    row_count = train_df.count()
    expressions = []
    for column in RAW_COLUMNS:
        expressions.extend(
            [
                F.sum(F.col(column).isNull().cast("long")).alias(f"null__{column}"),
                F.countDistinct(F.col(column)).alias(f"distinct__{column}"),
                F.min(F.col(column)).alias(f"min__{column}"),
                F.max(F.col(column)).alias(f"max__{column}"),
            ]
        )
    stats = train_df.agg(*expressions).first()
    types = {field.name: field.dataType.simpleString() for field in train_df.schema.fields}
    rows = []
    for column in RAW_COLUMNS:
        null_count = int(stats[f"null__{column}"] or 0)
        minimum = stats[f"min__{column}"]
        maximum = stats[f"max__{column}"]
        rows.append(
            (
                column,
                types[column],
                null_count,
                round(null_count / row_count, 8) if row_count else None,
                int(stats[f"distinct__{column}"] or 0),
                None if minimum is None else str(minimum),
                None if maximum is None else str(maximum),
            )
        )
    return train_df.sparkSession.createDataFrame(rows, schema=_PROFILE_SCHEMA)


def build_eda_tables(df: DataFrame) -> dict[str, DataFrame]:
    """Build the five fixed EDA tables using only the internal train split."""
    if SPLIT_COLUMN not in df.columns:
        raise ValueError(f"{SPLIT_COLUMN} is required before building EDA tables")
    train_df = df.filter(F.col(SPLIT_COLUMN) == "train")
    return {
        "column_profile": _column_profile(train_df),
        "default_rate_by_utilization": _utilization_table(train_df),
        "default_rate_by_age": _age_table(train_df),
        "default_rate_by_delinquency": _delinquency_table(train_df),
        "missing_income_analysis": _income_table(train_df),
    }
