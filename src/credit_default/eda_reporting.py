"""Write small EDA aggregates as auditable JSON and English-labelled charts."""

from __future__ import annotations

import json
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt
import pandas as pd
from pyspark.sql import DataFrame

from credit_default.eda import EDA_TABLE_NAMES

_FIGURE_NAMES = {
    "default_rate_by_utilization": "default_rate_by_utilization.png",
    "default_rate_by_age": "default_rate_by_age.png",
    "default_rate_by_delinquency": "default_rate_by_delinquency.png",
    "missing_income_analysis": "missing_income_analysis.png",
}
_TITLES = {
    "default_rate_by_utilization": "Default Rate by Utilization Bucket",
    "default_rate_by_age": "Default Rate by Age Bucket",
    "default_rate_by_delinquency": "Default Rate by Delinquency Severity",
    "missing_income_analysis": "Default Rate by Income Status",
}


def _json_value(value: object) -> object:
    if value is None:
        return None
    if hasattr(value, "item"):
        value = value.item()
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if pd.isna(value):
        return None
    return value


def _table_records(table_name: str, frame: DataFrame) -> list[dict[str, object]]:
    ordered = (
        frame.orderBy("column_name")
        if table_name == "column_profile"
        else frame.orderBy("bucket_order")
    )
    return [
        {key: _json_value(value) for key, value in record.items()}
        for record in ordered.toPandas().to_dict(orient="records")
    ]


def _write_rate_chart(table_name: str, frame: DataFrame, figure_dir: Path) -> Path:
    data = frame.orderBy("bucket_order").toPandas()
    rates = pd.to_numeric(data["default_rate"], errors="coerce")
    finite_rates = rates.dropna()
    y_max = max(1.0, float(finite_rates.max()) * 1.2) if not finite_rates.empty else 1.0

    figure, axis = plt.subplots(figsize=(10, 5.5))
    positions = list(range(len(data)))
    axis.bar(positions, rates, color="#2f6f9f")
    axis.set_title(_TITLES[table_name])
    axis.set_xlabel("Bucket")
    axis.set_ylabel("Default rate")
    axis.set_ylim(0.0, y_max)
    axis.set_xticks(positions, data["bucket"], rotation=30, ha="right")
    axis.grid(axis="y", alpha=0.25)
    figure.tight_layout()

    output = figure_dir / _FIGURE_NAMES[table_name]
    figure.savefig(output, dpi=160, bbox_inches="tight")
    plt.close(figure)
    return output


def write_eda_outputs(
    tables: dict[str, DataFrame],
    figure_dir: Path,
    summary_path: Path,
) -> None:
    """Overwrite the four report charts and the fixed-shape EDA JSON summary."""
    expected_tables = list(EDA_TABLE_NAMES)
    missing = [name for name in expected_tables if name not in tables]
    if missing:
        raise ValueError(f"missing EDA tables: {', '.join(missing)}")

    figure_dir = Path(figure_dir)
    summary_path = Path(summary_path)
    figure_dir.mkdir(parents=True, exist_ok=True)
    summary_path.parent.mkdir(parents=True, exist_ok=True)

    for table_name in _FIGURE_NAMES:
        _write_rate_chart(table_name, tables[table_name], figure_dir)

    summary = {
        "figures": sorted(_FIGURE_NAMES.values()),
        "tables": {
            table_name: _table_records(table_name, tables[table_name])
            for table_name in expected_tables
        },
    }
    summary_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
        encoding="utf-8",
    )
