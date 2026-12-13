"""Generate the reproducible S1 data profile JSON."""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession

from credit_default.config import load_config
from credit_default.data import read_raw_csv
from credit_default.reporting import build_s1_report, write_s1_report


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument("--output", default="reports/s1/data_profile.json")
    return parser.parse_args()


def main() -> None:
    args = _parse_args()
    config = load_config(config_path=args.config, environ={})
    spark = (
        SparkSession.builder.appName("s1-profile-data")
        .master(config.spark_master)
        .getOrCreate()
    )
    try:
        training = read_raw_csv(
            spark,
            config.raw_training_path,
            require_label=True,
        )
        testing = read_raw_csv(
            spark,
            config.raw_test_path,
            require_label=False,
        )
        report = build_s1_report(training, testing, config.split)
        output = write_s1_report(report, Path(args.output))
        print(f"S1 profile report written to {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
