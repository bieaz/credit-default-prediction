"""Auditable JSON reporting for S1 data quality and split evidence."""

from __future__ import annotations

import json
from dataclasses import asdict
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from credit_default.config import SplitConfig
from credit_default.quality import profile_dataframe
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
)
from credit_default.splitting import (
    SPLIT_COLUMN,
    assign_dataset_split,
)


def _schema_report(df: DataFrame) -> dict[str, object]:
    return {
        "id_column": ID_COLUMN,
        "label_column": LABEL_COLUMN,
        "feature_columns": list(FEATURE_COLUMNS),
        "columns": [
            {
                "name": field.name,
                "type": field.dataType.simpleString(),
                "nullable": field.nullable,
            }
            for field in df.schema.fields
        ],
    }


def _split_report(train_df: DataFrame, split_config: SplitConfig) -> dict[str, object]:
    assigned = assign_dataset_split(train_df, split_config)
    partition_rows = assigned.groupBy(SPLIT_COLUMN).agg(
        F.count(F.lit(1)).cast("long").alias("row_count"),
        F.sum((F.col(LABEL_COLUMN) == 1).cast("long")).alias("positive_count"),
    ).collect()

    partitions: dict[str, dict[str, int | float | None]] = {
        name: {"row_count": 0, "positive_count": 0, "positive_rate": None}
        for name in ("train", "validation", "test")
    }
    for row in partition_rows:
        row_count = int(row["row_count"])
        positive_count = int(row["positive_count"] or 0)
        partitions[row[SPLIT_COLUMN]] = {
            "row_count": row_count,
            "positive_count": positive_count,
            "positive_rate": (
                round(positive_count / row_count, 8) if row_count else None
            ),
        }

    return {
        "config": asdict(split_config),
        "partitions": partitions,
    }


def build_s1_report(
    train_df: DataFrame,
    test_df: DataFrame,
    split_config: SplitConfig,
) -> dict[str, object]:
    """Build a read-only report; no source data or cleaned output is written."""
    test_label_count = (
        test_df.filter(F.col(LABEL_COLUMN).isNotNull()).limit(1).count()
    )
    return {
        "schema": _schema_report(train_df),
        "training": {"quality": profile_dataframe(train_df).to_dict()},
        "testing": {
            "quality": profile_dataframe(test_df).to_dict(),
            "label_absent_by_design": test_label_count == 0,
        },
        "split": _split_report(train_df, split_config),
    }


def write_s1_report(report: dict[str, object], output_path: str | Path) -> Path:
    """Write deterministic UTF-8 JSON and return the output path."""
    path = Path(output_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8",
    )
    return path
