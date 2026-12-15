"""Training-only class weighting for class-imbalance comparisons."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.schemas import LABEL_COLUMN
from credit_default.splitting import SPLIT_COLUMN

CLASS_WEIGHT_COLUMN = "class_weight"


def _validate_training_split(df: DataFrame) -> None:
    if SPLIT_COLUMN not in df.columns:
        return
    is_non_train = F.col(SPLIT_COLUMN).isNull() | F.coalesce(
        F.col(SPLIT_COLUMN).cast("string") != F.lit("train"), F.lit(True)
    )
    if df.filter(is_non_train).limit(1).count() > 0:
        raise ValueError(
            f"{SPLIT_COLUMN} must contain only 'train' rows when adding class weights"
        )


def add_class_weights(
    train_df: DataFrame, *, label_col: str = LABEL_COLUMN
) -> DataFrame:
    """Return a new training DataFrame with balanced class weights."""
    _validate_training_split(train_df)

    invalid_label = F.col(label_col).isNull() | ~F.col(label_col).isin(0, 1)
    if train_df.filter(invalid_label).limit(1).count() > 0:
        raise ValueError(f"{label_col} must contain only non-null 0 or 1 labels")

    counts = train_df.agg(
        F.count(F.lit(1)).alias("total_count"),
        F.sum(F.when(F.col(label_col) == 1, 1).otherwise(0)).alias(
            "positive_count"
        ),
        F.sum(F.when(F.col(label_col) == 0, 1).otherwise(0)).alias(
            "negative_count"
        ),
    ).first()

    total_count = int(counts["total_count"] or 0)
    positive_count = int(counts["positive_count"] or 0)
    negative_count = int(counts["negative_count"] or 0)
    if total_count == 0:
        raise ValueError("cannot add class weights to an empty training DataFrame")
    if positive_count == 0 or negative_count == 0:
        raise ValueError("class weighting requires both classes in training data")

    positive_weight = total_count / (2.0 * positive_count)
    negative_weight = total_count / (2.0 * negative_count)

    return train_df.withColumn(
        CLASS_WEIGHT_COLUMN,
        F.when(F.col(label_col) == 1, F.lit(positive_weight))
        .otherwise(F.lit(negative_weight))
        .cast("double"),
    )
