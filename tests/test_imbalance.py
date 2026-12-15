from __future__ import annotations

import pytest
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from credit_default.imbalance import CLASS_WEIGHT_COLUMN, add_class_weights
from credit_default.schemas import LABEL_COLUMN
from credit_default.splitting import SPLIT_COLUMN


def test_add_class_weights_uses_balanced_formula(spark):
    df = spark.createDataFrame(
        [(0,), (0,), (0,), (1,)], [LABEL_COLUMN]
    )

    result = add_class_weights(df)
    weights = {
        row[LABEL_COLUMN]: row[CLASS_WEIGHT_COLUMN] for row in result.collect()
    }

    assert weights[1] == pytest.approx(2.0)
    assert weights[0] == pytest.approx(4.0 / 6.0)
    assert CLASS_WEIGHT_COLUMN not in df.columns
    assert CLASS_WEIGHT_COLUMN in result.columns


def test_add_class_weights_allows_explicit_train_split(spark):
    df = spark.createDataFrame(
        [(0, "train"), (1, "train")], [LABEL_COLUMN, SPLIT_COLUMN]
    )

    result = add_class_weights(df)

    assert result.count() == 2
    assert all(
        row[CLASS_WEIGHT_COLUMN] == pytest.approx(1.0)
        for row in result.collect()
    )


@pytest.mark.parametrize("bad_split", ["validation", "test", "", None])
def test_add_class_weights_rejects_non_train_split(spark, bad_split):
    df = spark.createDataFrame(
        [(0, "train"), (1, bad_split)], [LABEL_COLUMN, SPLIT_COLUMN]
    )

    with pytest.raises(ValueError, match="dataset_split"):
        add_class_weights(df)


def test_add_class_weights_rejects_empty_input(spark):
    schema = StructType([StructField(LABEL_COLUMN, IntegerType(), True)])
    df = spark.createDataFrame([], schema)

    with pytest.raises(ValueError, match="empty"):
        add_class_weights(df)


def test_add_class_weights_rejects_single_class(spark):
    df = spark.createDataFrame([(0,), (0,)], [LABEL_COLUMN])

    with pytest.raises(ValueError, match="both classes"):
        add_class_weights(df)


@pytest.mark.parametrize("bad_label", [None, -1, 2])
def test_add_class_weights_rejects_invalid_labels(spark, bad_label):
    schema = StructType([StructField(LABEL_COLUMN, IntegerType(), True)])
    df = spark.createDataFrame([(0,), (1,), (bad_label,)], schema)

    with pytest.raises(ValueError, match=LABEL_COLUMN):
        add_class_weights(df)


def test_add_class_weights_rejects_non_string_split_column(spark):
    df = spark.createDataFrame([(0, 0), (1, 1)], [LABEL_COLUMN, SPLIT_COLUMN])

    with pytest.raises(ValueError, match="dataset_split"):
        add_class_weights(df)
