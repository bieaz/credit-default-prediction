"""Raw CSV ingestion with an explicit, shared schema."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from credit_default.schemas import LABEL_COLUMN, RAW_CSV_SCHEMA


def read_raw_csv(
    spark: SparkSession,
    path: str,
    *,
    require_label: bool,
) -> DataFrame:
    """Read raw credit data without cleaning or changing its rows."""
    frame = (
        spark.read.schema(RAW_CSV_SCHEMA)
        .option("header", "true")
        .option("mode", "FAILFAST")
        .option("nullValue", "NA")
        .option("emptyValue", "")
        .csv(path)
    )

    if require_label and (
        frame.filter(F.col(LABEL_COLUMN).isNull() | ~F.col(LABEL_COLUMN).isin(0, 1))
        .limit(1)
        .count()
        > 0
    ):
        raise ValueError(
            f"{LABEL_COLUMN} must be non-null and contain only 0 or 1 when labels are required"
        )

    return frame
