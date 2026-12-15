from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from credit_default.cleaning import (
    AGE_OUT_OF_RANGE_COLUMN,
    INVALID_MONTHLY_INCOME_COLUMN,
    INVALID_REVOLVING_UTILIZATION_COLUMN,
    SPECIAL_PAST_DUE_COLUMN,
    clean_applications,
    summarize_cleaning,
)
from credit_default.config import load_config
from credit_default.data import read_raw_csv
from credit_default.eda import build_eda_tables
from credit_default.eda_reporting import write_eda_outputs
from credit_default.quality import PAST_DUE_COLUMNS, profile_dataframe
from credit_default.schemas import ID_COLUMN
from credit_default.splitting import SPLIT_COLUMN, assign_dataset_split

PROJECT_ROOT = Path(__file__).resolve().parents[2]
RATE_TABLES = (
    "default_rate_by_utilization",
    "default_rate_by_age",
    "default_rate_by_delinquency",
    "missing_income_analysis",
)


def test_real_s2_cleaning_split_eda_and_outputs(spark, tmp_path: Path) -> None:
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={},
    )
    raw = read_raw_csv(spark, config.raw_training_path, require_label=True).cache()
    cleaned = clean_applications(raw, require_label=True).cache()

    try:
        raw_profile = profile_dataframe(raw)
        summary = summarize_cleaning(raw, cleaned)

        assert raw_profile.row_count == 150000
        assert raw_profile.duplicate_row_count == 609
        assert summary["raw_row_count"] == 150000
        assert summary["cleaned_row_count"] == 149391
        assert summary["removed_duplicate_count"] == 609
        assert summary["special_past_due_code_row_count"] == 225
        assert summary["invalid_monthly_income_count"] == 1616
        assert summary["age_out_of_range_count"] == 14
        assert summary["invalid_revolving_utilization_count"] == 0
        assert cleaned.filter(F.col(SPECIAL_PAST_DUE_COLUMN)).count() == 225
        assert cleaned.filter(F.col(INVALID_MONTHLY_INCOME_COLUMN)).count() == 1616
        assert cleaned.filter(F.col(AGE_OUT_OF_RANGE_COLUMN)).count() == 14
        assert cleaned.filter(F.col(INVALID_REVOLVING_UTILIZATION_COLUMN)).count() == 0
        assert cleaned.filter(
            F.col(PAST_DUE_COLUMNS[0]).isin(96, 98)
            | F.col(PAST_DUE_COLUMNS[1]).isin(96, 98)
            | F.col(PAST_DUE_COLUMNS[2]).isin(96, 98)
        ).count() == 0

        assigned = assign_dataset_split(cleaned, config.split).cache()
        try:
            split_rows = {
                row[SPLIT_COLUMN]: int(row["row_count"])
                for row in assigned.groupBy(SPLIT_COLUMN)
                .agg(F.count(F.lit(1)).alias("row_count"))
                .collect()
            }
            assert set(split_rows) == {"train", "validation", "test"}
            assert sum(split_rows.values()) == 149391
            assert assigned.select(ID_COLUMN).distinct().count() == 149391

            tables = build_eda_tables(assigned)
            train_row_count = split_rows["train"]
            for table_name in RATE_TABLES:
                total = tables[table_name].agg(F.sum("row_count")).first()[0]
                assert int(total) == train_row_count
            assert tables["column_profile"].count() == 12

            figure_dir = tmp_path / "figures"
            summary_path = tmp_path / "reports" / "eda_summary.json"
            write_eda_outputs(tables, figure_dir, summary_path)
            expected_figures = {
                "default_rate_by_utilization.png",
                "default_rate_by_age.png",
                "default_rate_by_delinquency.png",
                "missing_income_analysis.png",
            }
            assert {path.name for path in figure_dir.glob("*.png")} == expected_figures
            assert all((figure_dir / name).stat().st_size > 0 for name in expected_figures)
            report = json.loads(summary_path.read_text(encoding="utf-8"))
            assert set(report["tables"]) == {
                "column_profile",
                *RATE_TABLES,
            }
        finally:
            assigned.unpersist()
    finally:
        cleaned.unpersist()
        raw.unpersist()
