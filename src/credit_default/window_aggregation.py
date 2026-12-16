"""Prediction decoding and event-time window aggregation for S6."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from credit_default.config import MySQLConfig
from credit_default.schemas import (
    KAFKA_TIMESTAMP_FORMAT,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RISK_BANDS,
    WINDOW_METRIC_COLUMNS,
)

_REQUIRED_KAFKA_COLUMNS = ("key", "value", "topic", "partition", "offset")
_REQUIRED_AGGREGATION_COLUMNS = (
    "is_valid",
    "application_id",
    "model_version",
    "event_time_ts",
    "probability_default",
    "prediction",
    "risk_band",
)
_KAFKA_TIMESTAMP_PATTERN = (
    r"^([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"\.([0-9]{3})(Z|[+-][0-9]{2}:[0-9]{2})$"
)
_OFFSET_PATTERN = r"^[+-]([0-9]{2}):([0-9]{2})$"
_VALID_COLUMN = "is_valid"
_CORRUPT_RECORD_COLUMN = "_corrupt_record"
_STRING_MESSAGE_FIELDS = tuple(
    field.name
    for field in PREDICTION_MESSAGE_SCHEMA.fields
    if isinstance(field.dataType, StringType)
)
_PARSED_MESSAGE_SCHEMA = StructType(
    [
        *PREDICTION_MESSAGE_SCHEMA.fields,
        StructField(_CORRUPT_RECORD_COLUMN, StringType(), True),
    ]
)


@dataclass(frozen=True)
class WindowBatchSummary:
    batch_id: int
    window_count: int
    mysql_inserted_count: int


def _valid_kafka_timestamp(column: Column) -> Column:
    """Validate the exact ISO-8601 shape used by KAFKA_TIMESTAMP_FORMAT."""
    matched = column.rlike(_KAFKA_TIMESTAMP_PATTERN)
    year = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 1).cast("int")
    month = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 2).cast("int")
    day = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 3).cast("int")
    hour = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 4).cast("int")
    minute = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 5).cast("int")
    second = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 6).cast("int")
    timezone = F.regexp_extract(column, _KAFKA_TIMESTAMP_PATTERN, 8)
    offset_hour = F.regexp_extract(timezone, _OFFSET_PATTERN, 1).cast("int")
    offset_minute = F.regexp_extract(timezone, _OFFSET_PATTERN, 2).cast("int")

    leap_year = (year % 4 == 0) & ((year % 100 != 0) | (year % 400 == 0))
    days_in_month = (
        F.when(month.isin(1, 3, 5, 7, 8, 10, 12), F.lit(31))
        .when(month.isin(4, 6, 9, 11), F.lit(30))
        .when(
            month == 2,
            F.when(leap_year, F.lit(29)).otherwise(F.lit(28)),
        )
        .otherwise(F.lit(0))
    )
    offset_total_minutes = offset_hour * 60 + offset_minute
    offset_valid = (timezone == "Z") | (
        (offset_minute >= 0)
        & (offset_minute <= 59)
        & (offset_total_minutes >= 0)
        & (offset_total_minutes <= 18 * 60)
    )
    valid = (
        matched
        & (year >= 1)
        & (year <= 9999)
        & (month >= 1)
        & (month <= 12)
        & (day >= 1)
        & (day <= days_in_month)
        & (hour >= 0)
        & (hour <= 23)
        & (minute >= 0)
        & (minute <= 59)
        & (second >= 0)
        & (second <= 59)
        & offset_valid
    )
    return F.coalesce(valid, F.lit(False))


def _json_field_is_string(raw_text: Column, field_name: str) -> Column:
    """Require the top-level field value to begin as a JSON string token.

    Spark's JSON reader coerces JSON numbers and booleans into StringType
    fields. The raw-text token check keeps the prediction contract strict while
    remaining a native Spark expression.
    """
    pattern = rf'(?:^|[,{{])\s*"{re.escape(field_name)}"\s*:\s*"'
    return raw_text.rlike(pattern)


def _non_blank(column: Column) -> Column:
    return column.isNotNull() & (F.trim(column) != F.lit(""))


def decode_prediction_messages(kafka_df: DataFrame) -> DataFrame:
    """Decode prediction topic rows and strictly validate the 9-field contract.

    Invalid JSON, wrong JSON value types, unsupported versions, malformed
    timestamps, probability or enum violations, and key/application mismatches
    are retained with ``is_valid = false`` instead of failing the stream.
    """
    missing = [
        column
        for column in _REQUIRED_KAFKA_COLUMNS
        if column not in kafka_df.columns
    ]
    if missing:
        raise ValueError(f"missing required Kafka column: {missing[0]}")

    raw_text = F.col("value").cast("string")
    parsed = F.from_json(
        raw_text,
        _PARSED_MESSAGE_SCHEMA,
        {
            "mode": "PERMISSIVE",
            "columnNameOfCorruptRecord": _CORRUPT_RECORD_COLUMN,
        },
    )
    prepared = kafka_df.select(
        F.concat_ws(
            ":",
            F.col("topic").cast("string"),
            F.col("partition").cast("string"),
            F.col("offset").cast("string"),
        ).alias("row_id"),
        F.col("topic").cast("string").alias("topic"),
        F.col("partition").cast("int").alias("partition"),
        F.col("offset").cast("long").alias("offset"),
        F.col("key").cast("string").alias("_kafka_key_text"),
        raw_text.alias("_raw_value_text"),
        parsed.alias("_parsed_message"),
    )

    def parsed_field(column: str) -> Column:
        return F.col("_parsed_message").getField(column)

    non_empty_value = _non_blank(F.col("_raw_value_text"))
    corrupt_record_is_null = parsed_field(_CORRUPT_RECORD_COLUMN).isNull()

    fields_present = F.lit(True)
    for field in PREDICTION_MESSAGE_SCHEMA.fields:
        fields_present = fields_present & parsed_field(field.name).isNotNull()

    string_types_valid = F.lit(True)
    for field_name in _STRING_MESSAGE_FIELDS:
        string_types_valid = string_types_valid & _json_field_is_string(
            F.col("_raw_value_text"),
            field_name,
        )

    application_id = parsed_field("application_id")
    model_version = parsed_field("model_version")
    probability = parsed_field("probability_default")
    prediction = parsed_field("prediction")
    risk_band = parsed_field("risk_band")

    schema_version_valid = parsed_field("schema_version") == F.lit(
        PREDICTION_MESSAGE_SCHEMA_VERSION
    )
    application_id_valid = _non_blank(application_id)
    model_version_valid = _non_blank(model_version)
    event_time = parsed_field("event_time")
    ingest_time = parsed_field("ingest_time")
    prediction_time = parsed_field("prediction_time")
    timestamps_valid = (
        _valid_kafka_timestamp(event_time)
        & _valid_kafka_timestamp(ingest_time)
        & _valid_kafka_timestamp(prediction_time)
    )
    probability_valid = (
        probability.isNotNull()
        & ~F.isnan(probability)
        & (probability >= F.lit(0.0))
        & (probability <= F.lit(1.0))
    )
    prediction_valid = prediction.isNotNull() & prediction.isin(0, 1)
    risk_band_valid = risk_band.isNotNull() & risk_band.isin(*RISK_BANDS)
    key_matches = F.col("_kafka_key_text") == application_id

    is_valid = F.coalesce(
        F.lit(True)
        & non_empty_value
        & corrupt_record_is_null
        & fields_present
        & string_types_valid
        & schema_version_valid
        & application_id_valid
        & model_version_valid
        & timestamps_valid
        & probability_valid
        & prediction_valid
        & risk_band_valid
        & key_matches,
        F.lit(False),
    )
    validated = prepared.withColumn(_VALID_COLUMN, is_valid)
    event_time_ts = F.when(
        F.col(_VALID_COLUMN),
        F.to_timestamp(event_time, KAFKA_TIMESTAMP_FORMAT),
    )

    return validated.select(
        F.col("row_id"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        *[
            parsed_field(field.name).alias(field.name)
            for field in PREDICTION_MESSAGE_SCHEMA.fields
        ],
        event_time_ts.alias("event_time_ts"),
        F.col(_VALID_COLUMN).alias(_VALID_COLUMN),
    )


def build_window_aggregation(
    decoded_df: DataFrame,
    *,
    window_duration: str,
    watermark_delay: str,
) -> DataFrame:
    """Build the append-mode event-time window aggregation for completed windows."""
    missing = [
        column
        for column in _REQUIRED_AGGREGATION_COLUMNS
        if column not in decoded_df.columns
    ]
    if missing:
        raise ValueError(f"missing required decoded column: {missing[0]}")

    valid_events = decoded_df.filter(F.col(_VALID_COLUMN))
    watermarked = valid_events.withWatermark("event_time_ts", watermark_delay)
    deduplicated = watermarked.dropDuplicatesWithinWatermark(
        ["application_id", "model_version", "event_time_ts"]
    )

    aggregated = deduplicated.groupBy(
        F.window("event_time_ts", window_duration).alias("window"),
        F.col("model_version"),
    ).agg(
        F.count(F.lit(1)).cast("long").alias("event_count"),
        F.count(F.when(F.col("prediction") == 1, F.lit(1)))
        .cast("long")
        .alias("default_count"),
        F.avg(F.col("probability_default"))
        .cast("double")
        .alias("avg_probability_default"),
        F.count(F.when(F.col("risk_band") == "LOW", F.lit(1)))
        .cast("long")
        .alias("low_risk_count"),
        F.count(F.when(F.col("risk_band") == "MEDIUM", F.lit(1)))
        .cast("long")
        .alias("medium_risk_count"),
        F.count(F.when(F.col("risk_band") == "HIGH", F.lit(1)))
        .cast("long")
        .alias("high_risk_count"),
    )

    return aggregated.select(
        F.date_format(F.col("window.start"), KAFKA_TIMESTAMP_FORMAT).alias(
            "window_start"
        ),
        F.date_format(F.col("window.end"), KAFKA_TIMESTAMP_FORMAT).alias(
            "window_end"
        ),
        F.col("model_version"),
        F.col("event_count"),
        F.col("default_count"),
        F.col("avg_probability_default"),
        F.col("low_risk_count"),
        F.col("medium_risk_count"),
        F.col("high_risk_count"),
    )


def process_window_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    mysql_config: MySQLConfig,
    write_mysql: Callable[[DataFrame, MySQLConfig], int],
) -> WindowBatchSummary:
    """Validate one completed-window batch and persist it through MySQL."""
    if batch_df.columns != list(WINDOW_METRIC_COLUMNS):
        raise ValueError(
            "window batch must exactly match WINDOW_METRIC_COLUMNS"
        )

    window_count = int(batch_df.count())
    if window_count == 0:
        return WindowBatchSummary(
            batch_id=batch_id,
            window_count=0,
            mysql_inserted_count=0,
        )

    inserted_count = write_mysql(batch_df, mysql_config)
    if isinstance(inserted_count, bool) or not isinstance(inserted_count, int):
        raise RuntimeError("write_mysql must return an integer inserted row count")
    if not 0 <= inserted_count <= window_count:
        raise RuntimeError(
            "write_mysql returned an inserted row count outside the window batch"
        )

    return WindowBatchSummary(
        batch_id=batch_id,
        window_count=window_count,
        mysql_inserted_count=inserted_count,
    )
