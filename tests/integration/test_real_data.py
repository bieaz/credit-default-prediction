from pathlib import Path

from pyspark.sql import functions as F

from credit_default.config import load_config
from credit_default.data import read_raw_csv
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_CSV_SCHEMA
from credit_default.splitting import SPLIT_COLUMN, split_dataframe


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_real_credit_data_contract_and_stable_split(spark):
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={},
    )
    training = read_raw_csv(
        spark,
        config.raw_training_path,
        require_label=True,
    ).cache()
    testing = read_raw_csv(
        spark,
        config.raw_test_path,
        require_label=False,
    ).cache()

    try:
        training_summary = training.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.countDistinct(ID_COLUMN).alias("row_id_count"),
            F.sum(F.col(LABEL_COLUMN).cast("long")).alias("positive_count"),
        ).first()
        testing_summary = testing.agg(
            F.count(F.lit(1)).alias("row_count"),
            F.countDistinct(ID_COLUMN).alias("row_id_count"),
            F.count(F.col(LABEL_COLUMN)).alias("label_count"),
        ).first()

        assert training.schema == RAW_CSV_SCHEMA
        assert training.columns[0] == ID_COLUMN
        assert testing.columns[0] == ID_COLUMN
        assert training_summary["row_count"] == 150000
        assert training_summary["row_id_count"] == 150000
        assert training_summary["positive_count"] == 10026
        assert testing_summary["row_count"] == 101503
        assert testing_summary["row_id_count"] == 101503
        assert testing_summary["label_count"] == 0

        frames = split_dataframe(training, config.split)
        partition_rows = (
            frames.train.select(SPLIT_COLUMN, LABEL_COLUMN)
            .unionByName(frames.validation.select(SPLIT_COLUMN, LABEL_COLUMN))
            .unionByName(frames.test.select(SPLIT_COLUMN, LABEL_COLUMN))
            .groupBy(SPLIT_COLUMN)
            .agg(
                F.count(F.lit(1)).alias("row_count"),
                F.sum(F.col(LABEL_COLUMN).cast("long")).alias("positive_count"),
            )
            .collect()
        )
        partitions = {
            row[SPLIT_COLUMN]: {
                "row_count": int(row["row_count"]),
                "positive_count": int(row["positive_count"]),
            }
            for row in partition_rows
        }

        assert {
            name: values["row_count"] for name, values in partitions.items()
        } == {
            "train": 105040,
            "validation": 22550,
            "test": 22410,
        }
        overall_positive_rate = 10026 / 150000
        for values in partitions.values():
            positive_rate = values["positive_count"] / values["row_count"]
            assert abs(positive_rate - overall_positive_rate) <= 0.001
    finally:
        training.unpersist()
        testing.unpersist()
