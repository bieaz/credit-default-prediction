"""Run S2 cleaning, EDA, Parquet output, and MySQL/JDBC verification."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from credit_default.cleaning import (
    CLEANING_FLAG_COLUMNS,
    clean_applications,
    summarize_cleaning,
)
from credit_default.config import AppConfig, load_config, mysql_environ
from credit_default.data import read_raw_csv
from credit_default.eda import EDA_TABLE_NAMES, build_eda_tables
from credit_default.eda_reporting import write_eda_outputs
from credit_default.mysql_io import read_table, write_dataframe
from credit_default.schemas import RAW_COLUMNS
from credit_default.splitting import SPLIT_COLUMN, assign_dataset_split


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="configs/local.yaml")
    parser.add_argument("--cleaned-output")
    return parser.parse_args()


def run_batch(
    spark: SparkSession,
    config: AppConfig,
    *,
    cleaned_output: str | None = None,
    figure_dir: Path = Path("reports/figures/s2"),
    summary_path: Path = Path("reports/s2/eda_summary.json"),
) -> dict[str, object]:
    """Execute the fixed S2 batch flow and fail on any JDBC count mismatch."""
    raw = read_raw_csv(spark, config.raw_training_path, require_label=True)
    cleaned = clean_applications(raw, require_label=True)
    assigned = assign_dataset_split(cleaned, config.split).cache()

    try:
        summary = summarize_cleaning(raw, cleaned)
        output_path = cleaned_output or config.cleaned_data_path
        assigned.write.mode("overwrite").parquet(output_path)

        persisted = spark.read.parquet(output_path)
        expected_columns = [*RAW_COLUMNS, *CLEANING_FLAG_COLUMNS, SPLIT_COLUMN]
        if persisted.columns != expected_columns:
            raise RuntimeError(
                "Parquet schema mismatch: "
                f"expected {expected_columns}, got {persisted.columns}"
            )
        persisted_count = persisted.count()
        if persisted_count != summary["cleaned_row_count"]:
            raise RuntimeError(
                "Parquet row count mismatch: "
                f"{persisted_count} != {summary['cleaned_row_count']}"
            )

        tables = build_eda_tables(assigned)
        write_eda_outputs(tables, Path(figure_dir), Path(summary_path))

        local_counts: dict[str, int] = {}
        readback_counts: dict[str, int] = {}
        for logical_name, physical_name in EDA_TABLE_NAMES.items():
            table = tables[logical_name]
            local_counts[logical_name] = int(table.count())
            write_dataframe(table, physical_name, "overwrite", config.mysql)

        for logical_name, physical_name in EDA_TABLE_NAMES.items():
            readback_count = int(read_table(spark, physical_name, config.mysql).count())
            readback_counts[logical_name] = readback_count
            if readback_count != local_counts[logical_name]:
                raise RuntimeError(
                    "MySQL JDBC readback count mismatch for "
                    f"{physical_name}: {readback_count} != {local_counts[logical_name]}"
                )

        expected_figures = {
            "default_rate_by_utilization.png",
            "default_rate_by_age.png",
            "default_rate_by_delinquency.png",
            "missing_income_analysis.png",
        }
        missing_figures = sorted(
            name for name in expected_figures if not (Path(figure_dir) / name).is_file()
        )
        if missing_figures:
            raise RuntimeError(f"missing EDA figures: {', '.join(missing_figures)}")

        return {
            **summary,
            "parquet_row_count": persisted_count,
            "eda_table_row_counts": local_counts,
            "mysql_readback_counts": readback_counts,
            "figure_count": len(expected_figures),
            "figure_dir": str(figure_dir),
            "summary_path": str(summary_path),
        }
    finally:
        assigned.unpersist()


def main() -> None:
    args = _parse_args()
    config = load_config(
        config_path=args.config,
        environ=mysql_environ(os.environ),
    )
    spark = (
        SparkSession.builder.appName("s2-cleaning-eda")
        .master(config.spark_master)
        .getOrCreate()
    )
    try:
        result = run_batch(
            spark,
            config,
            cleaned_output=args.cleaned_output,
        )
        print("S2 batch completed")
        for key in (
            "raw_row_count",
            "cleaned_row_count",
            "removed_duplicate_count",
            "age_out_of_range_count",
            "invalid_monthly_income_count",
            "invalid_revolving_utilization_count",
            "special_past_due_code_row_count",
            "parquet_row_count",
            "figure_count",
        ):
            print(f"{key}={result[key]}")
        print(
            "mysql_readback_counts="
            + json.dumps(result["mysql_readback_counts"], sort_keys=True)
        )
        print("eda_table_row_counts=" + json.dumps(result["eda_table_row_counts"], sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
