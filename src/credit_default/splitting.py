"""Deterministic hash-based train/validation/test assignment."""

from __future__ import annotations

import math
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.config import SplitConfig
from credit_default.schemas import ID_COLUMN

SPLIT_COLUMN = "dataset_split"
BUCKET_COUNT = 10_000


@dataclass(frozen=True)
class SplitFrames:
    train: DataFrame
    validation: DataFrame
    test: DataFrame


def _split_boundaries(split: SplitConfig) -> tuple[int, int]:
    ratios = (split.train_ratio, split.validation_ratio, split.test_ratio)
    if any(ratio <= 0 for ratio in ratios):
        raise ValueError("split ratios must all be positive")
    if not math.isclose(sum(ratios), 1.0, rel_tol=0.0, abs_tol=1e-9):
        raise ValueError("split ratios must sum to 1.0")

    train_boundary = round(split.train_ratio * BUCKET_COUNT)
    validation_boundary = round(
        (split.train_ratio + split.validation_ratio) * BUCKET_COUNT
    )
    if not 0 < train_boundary < validation_boundary <= BUCKET_COUNT:
        raise ValueError("split ratios do not produce valid bucket boundaries")
    return train_boundary, validation_boundary


def assign_dataset_split(df: DataFrame, split: SplitConfig) -> DataFrame:
    """Assign a stable split without using the label or changing feature columns."""
    train_boundary, validation_boundary = _split_boundaries(split)
    bucket = F.pmod(
        F.xxhash64(F.col(ID_COLUMN), F.lit(split.seed)),
        F.lit(BUCKET_COUNT),
    )
    split_column = (
        F.when(bucket < train_boundary, F.lit("train"))
        .when(bucket < validation_boundary, F.lit("validation"))
        .otherwise(F.lit("test"))
    )
    return df.withColumn(SPLIT_COLUMN, split_column)


def split_dataframe(df: DataFrame, split: SplitConfig) -> SplitFrames:
    """Return three disjoint views whose union is the complete input DataFrame."""
    assigned = assign_dataset_split(df, split)
    return SplitFrames(
        train=assigned.filter(F.col(SPLIT_COLUMN) == "train"),
        validation=assigned.filter(F.col(SPLIT_COLUMN) == "validation"),
        test=assigned.filter(F.col(SPLIT_COLUMN) == "test"),
    )
