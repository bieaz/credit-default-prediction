from __future__ import annotations

import json
import math
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from credit_default.eda_reporting import write_eda_outputs

RATE_SCHEMA = (
    "bucket_order int, bucket string, row_count long, "
    "default_count long, default_rate double"
)
PROFILE_SCHEMA = (
    "column_name string, data_type string, null_count long, null_rate double, "
    "distinct_count long, min_value string, max_value string"
)
TABLE_KEYS = [
    "column_profile",
    "default_rate_by_utilization",
    "default_rate_by_age",
    "default_rate_by_delinquency",
    "missing_income_analysis",
]


def _rate_frame(spark: SparkSession, key: str) -> DataFrame:
    buckets = {
        "default_rate_by_utilization": [("missing", 0.5), ("zero", 0.1)],
        "default_rate_by_age": [("<18", None), ("18-25", 0.25)],
        "default_rate_by_delinquency": [("none", 0.0), ("4+", 0.5)],
        "missing_income_analysis": [
            ("nonpositive", 0.4),
            ("missing", 0.2),
            ("valid", 0.1),
        ],
    }[key]
    return spark.createDataFrame(
        [
            (order, bucket, 10, defaults, rate)
            for order, (bucket, rate) in enumerate(buckets)
            for defaults in [int((rate or 0) * 10)]
        ],
        schema=RATE_SCHEMA,
    )


@pytest.fixture(scope="module")
def eda_tables(spark: SparkSession) -> dict[str, DataFrame]:
    return {
        "column_profile": spark.createDataFrame(
            [
                (
                    "MonthlyIncome",
                    "double",
                    2,
                    0.2,
                    4,
                    "0.0",
                    "5000.0",
                )
            ],
            schema=PROFILE_SCHEMA,
        ),
        "default_rate_by_utilization": _rate_frame(
            spark, "default_rate_by_utilization"
        ),
        "default_rate_by_age": _rate_frame(spark, "default_rate_by_age"),
        "default_rate_by_delinquency": _rate_frame(
            spark, "default_rate_by_delinquency"
        ),
        "missing_income_analysis": _rate_frame(spark, "missing_income_analysis"),
    }


def _assert_finite_json_values(value: object) -> None:
    if isinstance(value, dict):
        for nested in value.values():
            _assert_finite_json_values(nested)
    elif isinstance(value, list):
        for nested in value:
            _assert_finite_json_values(nested)
    elif isinstance(value, float):
        assert math.isfinite(value)


def test_write_eda_outputs_creates_four_png_and_summary(
    eda_tables: dict[str, DataFrame], tmp_path: Path
) -> None:
    figure_dir = tmp_path / "figures"
    summary_path = tmp_path / "s2" / "eda_summary.json"
    expected = {
        "default_rate_by_utilization.png",
        "default_rate_by_age.png",
        "default_rate_by_delinquency.png",
        "missing_income_analysis.png",
    }

    write_eda_outputs(eda_tables, figure_dir, summary_path)

    assert {path.name for path in figure_dir.glob("*.png")} == expected
    assert all((figure_dir / name).stat().st_size > 0 for name in expected)
    raw_summary = summary_path.read_text(encoding="utf-8")
    summary = json.loads(raw_summary)
    assert list(summary) == ["figures", "tables"]
    assert summary["figures"] == sorted(expected)
    assert list(summary["tables"]) == TABLE_KEYS
    assert set(summary["tables"]) == set(TABLE_KEYS)
    assert summary["tables"]["default_rate_by_utilization"][0]["bucket"] == "missing"
    assert "NaN" not in raw_summary
    assert "Infinity" not in raw_summary
    _assert_finite_json_values(summary)


def test_write_eda_outputs_overwrites_existing_outputs(
    eda_tables: dict[str, DataFrame], tmp_path: Path
) -> None:
    figure_dir = tmp_path / "figures"
    summary_path = tmp_path / "s2" / "eda_summary.json"
    figure_dir.mkdir(parents=True)
    summary_path.parent.mkdir(parents=True)
    (figure_dir / "default_rate_by_age.png").write_bytes(b"stale")
    summary_path.write_text("not json", encoding="utf-8")

    write_eda_outputs(eda_tables, figure_dir, summary_path)
    write_eda_outputs(eda_tables, figure_dir, summary_path)

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert len(summary["tables"]["default_rate_by_age"]) == 2
    assert "not json" not in summary_path.read_text(encoding="utf-8")
