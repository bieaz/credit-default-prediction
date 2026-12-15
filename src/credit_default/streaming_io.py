"""Kafka message decoding and micro-batch orchestration for S5 online inference."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import Column, DataFrame, functions as F

from credit_default.config import AppConfig, KafkaConfig, MySQLConfig
from credit_default.prediction import LoadedPredictionModel, predict_dataframe
from credit_default.replay import format_kafka_timestamp
from credit_default.schemas import (
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA,
    RAW_MESSAGE_SCHEMA_VERSION,
)

_REQUIRED_KAFKA_COLUMNS = ("value", "topic", "partition", "offset")
_KAFKA_TIMESTAMP_PATTERN = (
    r"^([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})"
    r"\.([0-9]{3})(Z|[+-][0-9]{2}:[0-9]{2})$"
)
_OFFSET_PATTERN = r"^[+-]([0-9]{2}):([0-9]{2})$"
_VALID_COLUMN = "is_valid"


@dataclass(frozen=True)
class BatchSummary:
    batch_id: int
    input_count: int
    valid_count: int
    invalid_count: int
    mysql_inserted_count: int
    kafka_published_count: int
    prediction_time: str


def _current_aware_datetime() -> datetime:
    return datetime.now().astimezone()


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

    leap_year = (year % 4 == 0) & (
        (year % 100 != 0) | (year % 400 == 0)
    )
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


def decode_raw_messages(kafka_df: DataFrame) -> DataFrame:
    """Decode Kafka source rows and mark records valid for S5 prediction.

    Malformed JSON, missing/invalid envelope fields, and unsupported
    schema versions are retained with ``is_valid = false`` so the micro-batch
    can count and skip them without failing the stream. Null feature fields
    remain valid and are delegated to the saved ImputerModel.
    """
    missing = [
        column for column in _REQUIRED_KAFKA_COLUMNS if column not in kafka_df.columns
    ]
    if missing:
        raise ValueError(f"missing required Kafka column: {missing[0]}")

    raw_text = F.col("value").cast("string")
    parsed = F.from_json(raw_text, RAW_MESSAGE_SCHEMA)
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
        raw_text.alias("_raw_value_text"),
        parsed.alias("_raw_message"),
    )

    def parsed_field(column: str) -> Column:
        return F.col("_raw_message").getField(column)

    non_empty_value = F.col("_raw_value_text").isNotNull() & (
        F.trim(F.col("_raw_value_text")) != F.lit("")
    )
    schema_version_valid = parsed_field("schema_version") == F.lit(
        RAW_MESSAGE_SCHEMA_VERSION
    )
    application_id = parsed_field("application_id")
    application_id_valid = application_id.isNotNull() & (
        F.trim(application_id) != F.lit("")
    )
    event_time_valid = _valid_kafka_timestamp(parsed_field("event_time"))
    ingest_time_valid = _valid_kafka_timestamp(parsed_field("ingest_time"))
    is_valid = F.coalesce(
        non_empty_value
        & schema_version_valid
        & application_id_valid
        & event_time_valid
        & ingest_time_valid,
        F.lit(False),
    )

    return prepared.withColumn(_VALID_COLUMN, is_valid).select(
        F.col("row_id"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        *[
            parsed_field(field.name).alias(field.name)
            for field in RAW_MESSAGE_SCHEMA.fields
        ],
        F.col(_VALID_COLUMN),
    )


def _count_decoded_records(decoded_df: DataFrame) -> tuple[int, int]:
    counts = decoded_df.agg(
        F.count(F.lit(1)).alias("input_count"),
        F.count(F.when(F.col(_VALID_COLUMN), F.lit(1))).alias("valid_count"),
    ).collect()[0]
    return int(counts["input_count"]), int(counts["valid_count"])


def _valid_raw_messages(decoded_df: DataFrame) -> DataFrame:
    return decoded_df.filter(F.col(_VALID_COLUMN)).select(
        "row_id",
        *RAW_MESSAGE_COLUMNS,
    )


def _validate_inserted_count(value: object, valid_count: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise RuntimeError("write_mysql must return an integer")
    if not 0 <= value <= valid_count:
        raise RuntimeError(
            "write_mysql returned a row count outside the valid prediction batch"
        )
    return value


def _validate_published_count(value: object, valid_count: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value != valid_count:
        raise RuntimeError(
            f"publish_predictions must publish all {valid_count} valid predictions"
        )
    return value


def process_micro_batch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    model: LoadedPredictionModel,
    config: AppConfig,
    write_mysql: Callable[[DataFrame, MySQLConfig], int],
    publish_predictions: Callable[[DataFrame, KafkaConfig], int],
) -> BatchSummary:
    """Decode, predict, persist, and publish one Kafka micro-batch in order."""
    prediction_time = _current_aware_datetime()
    prediction_time_text = format_kafka_timestamp(prediction_time)

    decoded = decode_raw_messages(batch_df)
    input_count, valid_count = _count_decoded_records(decoded)
    invalid_count = input_count - valid_count
    if valid_count == 0:
        return BatchSummary(
            batch_id=batch_id,
            input_count=input_count,
            valid_count=0,
            invalid_count=invalid_count,
            mysql_inserted_count=0,
            kafka_published_count=0,
            prediction_time=prediction_time_text,
        )

    predictions = predict_dataframe(
        _valid_raw_messages(decoded),
        model,
        prediction_time=prediction_time,
    )
    inserted_count = _validate_inserted_count(
        write_mysql(predictions, config.mysql),
        valid_count,
    )
    published_count = _validate_published_count(
        publish_predictions(predictions, config.kafka),
        valid_count,
    )
    return BatchSummary(
        batch_id=batch_id,
        input_count=input_count,
        valid_count=valid_count,
        invalid_count=invalid_count,
        mysql_inserted_count=inserted_count,
        kafka_published_count=published_count,
        prediction_time=prediction_time_text,
    )


def build_prediction_kafka_records(
    prediction_df: DataFrame,
    topic: str,
) -> DataFrame:
    """Build Kafka sink columns with a strict ordered 9-field JSON payload."""
    if prediction_df.columns != list(PREDICTION_MESSAGE_COLUMNS):
        raise ValueError(
            "prediction batch must exactly match PREDICTION_MESSAGE_COLUMNS"
        )

    message_struct = F.struct(
        *[
            F.col(field.name).cast(field.dataType).alias(field.name)
            for field in PREDICTION_MESSAGE_SCHEMA.fields
        ]
    )
    payload = F.to_json(message_struct, {"ignoreNullFields": "false"})
    return prediction_df.select(
        F.lit(topic).cast("string").alias("topic"),
        F.col("application_id").cast("binary").alias("key"),
        payload.cast("binary").alias("value"),
    )


def _write_kafka_records(records: DataFrame, kafka_config: KafkaConfig) -> None:
    (
        records.write.format("kafka")
        .option("kafka.bootstrap.servers", kafka_config.bootstrap_servers)
        .save()
    )


def publish_prediction_messages(
    prediction_df: DataFrame,
    kafka_config: KafkaConfig,
) -> int:
    """Publish every valid prediction to the configured Kafka prediction topic."""
    records = build_prediction_kafka_records(
        prediction_df,
        kafka_config.prediction_topic,
    )
    published_count = records.count()
    if published_count == 0:
        return 0
    _write_kafka_records(records, kafka_config)
    return int(published_count)
