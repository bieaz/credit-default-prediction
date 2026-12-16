from __future__ import annotations

import json
from dataclasses import fields
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    BinaryType,
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from credit_default.config import MySQLConfig
from credit_default.schemas import (
    KAFKA_TIMESTAMP_FORMAT,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    WINDOW_METRIC_COLUMNS,
)
from credit_default.window_aggregation import (
    WindowBatchSummary,
    build_window_aggregation,
    decode_prediction_messages,
    process_window_batch,
)

_TOPIC = "credit_predictions"
_DEFAULT_APP_ID = "cs-test-1"
_DEFAULT_MODEL_VERSION = "s6-test-v1"
_DEFAULT_EVENT_TIME = "2026-12-15T10:00:00.000+08:00"
_DEFAULT_INGEST_TIME = "2026-12-15T10:01:00.000+08:00"
_DEFAULT_PREDICTION_TIME = "2026-12-15T10:02:00.000+08:00"
_MYSQL_CONFIG = MySQLConfig(
    host="127.0.0.1",
    port=3306,
    database="credit_default",
    user="credit_user",
    password="unit-test-secret",
)

_STATIC_KAFKA_SCHEMA = StructType(
    [
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
    ]
)

_STREAM_KAFKA_SCHEMA = StructType(
    [
        StructField("key", StringType(), True),
        StructField("value", StringType(), True),
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
    ]
)

_WINDOW_METRIC_SCHEMA = StructType(
    [
        StructField("window_start", StringType(), False),
        StructField("window_end", StringType(), False),
        StructField("model_version", StringType(), False),
        StructField("event_count", LongType(), False),
        StructField("default_count", LongType(), False),
        StructField("avg_probability_default", DoubleType(), False),
        StructField("low_risk_count", LongType(), False),
        StructField("medium_risk_count", LongType(), False),
        StructField("high_risk_count", LongType(), False),
    ]
)

_DEFAULT_KEY = object()


def _valid_prediction(**overrides: object) -> dict[str, object]:
    payload: dict[str, object] = {
        "schema_version": PREDICTION_MESSAGE_SCHEMA_VERSION,
        "application_id": _DEFAULT_APP_ID,
        "event_time": _DEFAULT_EVENT_TIME,
        "ingest_time": _DEFAULT_INGEST_TIME,
        "prediction_time": _DEFAULT_PREDICTION_TIME,
        "probability_default": 0.73,
        "prediction": 1,
        "risk_band": "HIGH",
        "model_version": _DEFAULT_MODEL_VERSION,
    }
    payload.update(overrides)
    return payload


def _window_event(**overrides: object) -> dict[str, object]:
    return _valid_prediction(
        ingest_time="2026-12-16T08:00:00.000+08:00",
        prediction_time="2026-12-16T08:01:00.000+08:00",
        **overrides,
    )


def _encode_value(value: object) -> bytes | str | None:
    if isinstance(value, dict):
        return json.dumps(
            value,
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8")
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, (bytes, bytearray)) or value is None:
        return value
    raise TypeError(f"unsupported test value: {type(value)!r}")


def _static_kafka_row(
    value: object,
    *,
    key: object = _DEFAULT_KEY,
    topic: str = _TOPIC,
    partition: int = 0,
    offset: int = 0,
) -> tuple[bytes | None, bytes | str | None, str, int, int]:
    if key is _DEFAULT_KEY:
        application_id = value.get("application_id") if isinstance(value, dict) else None
        key_bytes = (
            application_id.encode("utf-8")
            if isinstance(application_id, str)
            else None
        )
    elif isinstance(key, (bytes, bytearray)) or key is None:
        key_bytes = key
    else:
        raise TypeError(f"unsupported key value: {type(key)!r}")
    return (key_bytes, _encode_value(value), topic, partition, offset)


def _static_kafka_frame(
    spark: SparkSession,
    values: list[object],
    *,
    keys: list[object] | None = None,
    partition: int = 2,
    start_offset: int = 17,
) -> DataFrame:
    rows = []
    for index, value in enumerate(values):
        key = _DEFAULT_KEY if keys is None else keys[index]
        rows.append(
            _static_kafka_row(
                value,
                key=key,
                partition=partition,
                offset=start_offset + index,
            )
        )
    return spark.createDataFrame(rows, schema=_STATIC_KAFKA_SCHEMA)


def _stream_row(payload: dict[str, object], *, offset: int) -> dict[str, object]:
    return {
        "key": str(payload["application_id"]),
        "value": json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
        "topic": _TOPIC,
        "partition": 0,
        "offset": offset,
    }


def _write_stream_file(
    path: Path,
    payloads: list[dict[str, object]],
    *,
    start_offset: int,
) -> int:
    rows = [
        _stream_row(payload, offset=start_offset + index)
        for index, payload in enumerate(payloads)
    ]
    path.write_text(
        "\n".join(json.dumps(row, ensure_ascii=False) for row in rows),
        encoding="utf-8",
    )
    return start_offset + len(rows)


def _start_window_query(
    spark: SparkSession,
    source_dir: Path,
    checkpoint_dir: Path,
    captured: list[tuple[int, dict[str, Any]]],
) -> tuple[DataFrame, Any]:
    kafka_stream = (
        spark.readStream.schema(_STREAM_KAFKA_SCHEMA)
        .option("maxFilesPerTrigger", 1)
        .json(source_dir.as_uri())
    )
    decoded = decode_prediction_messages(kafka_stream)
    aggregated = build_window_aggregation(
        decoded,
        window_duration="10 seconds",
        watermark_delay="20 seconds",
    )

    def capture_batch(batch_df: DataFrame, batch_id: int) -> None:
        rows = batch_df.orderBy("window_start", "model_version").collect()
        if rows:
            captured.extend((batch_id, row.asDict()) for row in rows)

    query = (
        aggregated.writeStream.outputMode("append")
        .option("checkpointLocation", checkpoint_dir.as_uri())
        .trigger(processingTime="100 milliseconds")
        .foreachBatch(capture_batch)
        .start()
    )
    return aggregated, query


@pytest.fixture
def shanghai_spark(spark: SparkSession):
    previous_timezone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Shanghai")
    try:
        yield spark
    finally:
        spark.conf.set("spark.sql.session.timeZone", previous_timezone)


def test_decode_prediction_messages_decodes_valid_payload_and_event_time(
    spark: SparkSession,
) -> None:
    zulu = _valid_prediction(
        application_id="cs-test-z",
        event_time="2026-12-15T02:00:00.000Z",
    )
    offset = _valid_prediction(
        application_id="cs-test-offset",
        event_time="2026-12-15T10:00:00.000+08:00",
    )
    frame = spark.createDataFrame(
        [
            _static_kafka_row(zulu, topic=_TOPIC, partition=2, offset=17),
            _static_kafka_row(offset, topic=_TOPIC, partition=2, offset=18),
        ],
        schema=_STATIC_KAFKA_SCHEMA,
    )

    decoded = decode_prediction_messages(frame)
    rows = decoded.orderBy("offset").collect()

    assert decoded.columns == [
        "row_id",
        "topic",
        "partition",
        "offset",
        "schema_version",
        "application_id",
        "event_time",
        "ingest_time",
        "prediction_time",
        "probability_default",
        "prediction",
        "risk_band",
        "model_version",
        "event_time_ts",
        "is_valid",
    ]
    assert decoded.schema["partition"].dataType == IntegerType()
    assert decoded.schema["offset"].dataType == LongType()
    assert decoded.schema["event_time_ts"].dataType == TimestampType()
    assert decoded.schema["is_valid"].dataType == BooleanType()
    assert [row.row_id for row in rows] == [
        "credit_predictions:2:17",
        "credit_predictions:2:18",
    ]
    assert all(row.is_valid for row in rows)
    assert rows[0].schema_version == PREDICTION_MESSAGE_SCHEMA_VERSION
    assert rows[0].application_id == "cs-test-z"
    assert rows[0].probability_default == pytest.approx(0.73)
    assert rows[0].prediction == 1
    assert rows[0].risk_band == "HIGH"
    assert rows[0].model_version == _DEFAULT_MODEL_VERSION

    expected_epoch = int(
        datetime(2026, 12, 15, 2, 0, tzinfo=timezone.utc).timestamp()
    )
    epochs = (
        decoded.select(F.unix_timestamp("event_time_ts").alias("epoch"))
        .orderBy("offset")
        .collect()
    )
    assert [int(row.epoch) for row in epochs] == [expected_epoch, expected_epoch]


def test_decode_prediction_messages_marks_invalid_records_without_raising(
    spark: SparkSession,
) -> None:
    wrong_version = _valid_prediction(schema_version="s4-v0")
    missing_version = _valid_prediction()
    missing_version.pop("schema_version")
    missing_application_id = _valid_prediction()
    missing_application_id.pop("application_id")
    blank_application_id = _valid_prediction(application_id="   ")
    blank_model_version = _valid_prediction(model_version=" ")
    key_mismatch = _valid_prediction(application_id="cs-test-1")

    missing_or_null_fields = []
    for field_name in PREDICTION_MESSAGE_COLUMNS:
        missing_payload = _valid_prediction()
        missing_payload.pop(field_name)
        missing_or_null_fields.append(missing_payload)
        missing_or_null_fields.append(_valid_prediction(**{field_name: None}))

    invalid_payloads: list[object] = [
        b"{broken",
        b"",
        b"   ",
        None,
        b"[]",
        b"null",
        wrong_version,
        missing_version,
        missing_application_id,
        blank_application_id,
        blank_model_version,
        _valid_prediction(event_time="2026-12-15T10:00:00+08:00"),
        _valid_prediction(ingest_time="2026-02-30T10:00:00.000+08:00"),
        _valid_prediction(prediction_time="2026-12-15T10:00:00.000+0800"),
        _valid_prediction(probability_default=-0.01),
        _valid_prediction(probability_default=1.01),
        _valid_prediction(probability_default=float("nan")),
        _valid_prediction(probability_default=float("inf")),
        _valid_prediction(probability_default="0.73"),
        _valid_prediction(prediction=-1),
        _valid_prediction(prediction=2),
        _valid_prediction(prediction="1"),
        _valid_prediction(prediction=1.0),
        _valid_prediction(prediction=True),
        _valid_prediction(risk_band="UNKNOWN"),
        _valid_prediction(risk_band=""),
        _valid_prediction(risk_band=1),
        *missing_or_null_fields,
    ]
    keys: list[object] = [_DEFAULT_KEY] * len(invalid_payloads)
    keys[invalid_payloads.index(key_mismatch)] = b"different-key"
    invalid_payloads.append(key_mismatch)
    keys.append(b"different-key")
    invalid_payloads.append(_valid_prediction())
    keys.append(None)

    frame = _static_kafka_frame(spark, invalid_payloads, keys=keys)
    decoded = decode_prediction_messages(frame)
    rows = decoded.orderBy("offset").collect()

    assert len(rows) == len(invalid_payloads)
    assert all(row.is_valid is False for row in rows)


def test_decode_prediction_messages_requires_all_kafka_columns(
    spark: SparkSession,
) -> None:
    frame = _static_kafka_frame(spark, [_valid_prediction()])

    for column in ("key", "value", "topic", "partition", "offset"):
        with pytest.raises(ValueError, match=column):
            decode_prediction_messages(frame.drop(column))


def test_build_window_aggregation_requires_decoded_event_columns(
    spark: SparkSession,
) -> None:
    decoded = decode_prediction_messages(
        _static_kafka_frame(spark, [_valid_prediction()])
    )

    with pytest.raises(ValueError, match="model_version"):
        build_window_aggregation(
            decoded.drop("model_version"),
            window_duration="10 seconds",
            watermark_delay="20 seconds",
        )


def test_build_window_aggregation_emits_completed_windows_with_metrics_and_dedup(
    shanghai_spark: SparkSession,
    tmp_path: Path,
) -> None:
    spark = shanghai_spark
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    captured: list[tuple[int, dict[str, Any]]] = []
    aggregated, query = _start_window_query(
        spark,
        source_dir,
        tmp_path / "checkpoint",
        captured,
    )

    try:
        assert aggregated.columns == list(WINDOW_METRIC_COLUMNS)
        assert aggregated.schema["window_start"].dataType == StringType()
        assert aggregated.schema["window_end"].dataType == StringType()
        assert aggregated.schema["event_count"].dataType == LongType()
        assert aggregated.schema["avg_probability_default"].dataType == DoubleType()

        next_offset = _write_stream_file(
            source_dir / "0001.json",
            [
                _window_event(
                    application_id="app-1",
                    event_time="2026-12-15T02:00:00.000Z",
                    probability_default=0.2,
                    prediction=0,
                    risk_band="LOW",
                ),
                _window_event(
                    application_id="app-1",
                    event_time="2026-12-15T02:00:00.000Z",
                    probability_default=0.2,
                    prediction=0,
                    risk_band="LOW",
                ),
                _window_event(
                    application_id="app-2",
                    event_time="2026-12-15T10:00:05.000+08:00",
                    probability_default=0.8,
                    prediction=1,
                    risk_band="HIGH",
                ),
                _window_event(
                    application_id="app-3",
                    event_time="2026-12-15T10:00:07.000+08:00",
                    probability_default=0.5,
                    prediction=0,
                    risk_band="MEDIUM",
                ),
                _window_event(
                    application_id="app-1",
                    event_time="2026-12-15T10:00:09.000+08:00",
                    probability_default=0.4,
                    prediction=0,
                    risk_band="LOW",
                ),
                _window_event(
                    application_id="app-4",
                    model_version="s6-test-v2",
                    event_time="2026-12-15T10:00:03.000+08:00",
                    probability_default=0.6,
                    prediction=1,
                    risk_band="MEDIUM",
                ),
            ],
            start_offset=0,
        )
        query.processAllAvailable()
        assert captured == []

        next_offset = _write_stream_file(
            source_dir / "0002.json",
            [
                _window_event(
                    application_id="app-1",
                    event_time="2026-12-15T02:00:00.000Z",
                    probability_default=0.2,
                    prediction=0,
                    risk_band="LOW",
                )
            ],
            start_offset=next_offset,
        )
        query.processAllAvailable()
        assert captured == []

        _write_stream_file(
            source_dir / "0003.json",
            [
                _window_event(
                    application_id="advance-window",
                    event_time="2026-12-15T10:00:35.000+08:00",
                    probability_default=0.1,
                    prediction=0,
                    risk_band="LOW",
                )
            ],
            start_offset=next_offset,
        )
        query.processAllAvailable()
    finally:
        query.stop()

    assert len(captured) == 2
    emitted = {row["model_version"]: row for _, row in captured}
    assert set(emitted) == {"s6-test-v1", "s6-test-v2"}

    v1 = emitted["s6-test-v1"]
    assert v1["window_start"] == "2026-12-15T10:00:00.000+08:00"
    assert v1["window_end"] == "2026-12-15T10:00:10.000+08:00"
    assert v1["event_count"] == 4
    assert v1["default_count"] == 1
    assert v1["avg_probability_default"] == pytest.approx(0.475)
    assert v1["low_risk_count"] == 2
    assert v1["medium_risk_count"] == 1
    assert v1["high_risk_count"] == 1

    v2 = emitted["s6-test-v2"]
    assert v2["window_start"] == "2026-12-15T10:00:00.000+08:00"
    assert v2["window_end"] == "2026-12-15T10:00:10.000+08:00"
    assert v2["event_count"] == 1
    assert v2["default_count"] == 1
    assert v2["avg_probability_default"] == pytest.approx(0.6)
    assert v2["low_risk_count"] == 0
    assert v2["medium_risk_count"] == 1
    assert v2["high_risk_count"] == 0


def test_build_window_aggregation_drops_late_events_beyond_watermark(
    shanghai_spark: SparkSession,
    tmp_path: Path,
) -> None:
    spark = shanghai_spark
    source_dir = tmp_path / "source"
    source_dir.mkdir()
    captured: list[tuple[int, dict[str, Any]]] = []
    aggregated, query = _start_window_query(
        spark,
        source_dir,
        tmp_path / "checkpoint",
        captured,
    )

    try:
        assert aggregated.columns == list(WINDOW_METRIC_COLUMNS)
        next_offset = _write_stream_file(
            source_dir / "0001.json",
            [
                _window_event(
                    application_id="late-window",
                    event_time="2026-12-15T10:00:01.000+08:00",
                    probability_default=0.3,
                    prediction=0,
                    risk_band="LOW",
                )
            ],
            start_offset=0,
        )
        query.processAllAvailable()
        assert captured == []

        next_offset = _write_stream_file(
            source_dir / "0002.json",
            [
                _window_event(
                    application_id="advance-watermark",
                    event_time="2026-12-15T10:00:35.000+08:00",
                    probability_default=0.9,
                    prediction=1,
                    risk_band="HIGH",
                )
            ],
            start_offset=next_offset,
        )
        query.processAllAvailable()
        assert len(captured) == 1
        assert query.lastProgress is not None
        emitted_batch_id = int(query.lastProgress["batchId"])

        _write_stream_file(
            source_dir / "0003.json",
            [
                _window_event(
                    application_id="too-late",
                    event_time="2026-12-15T10:00:05.000+08:00",
                    probability_default=0.99,
                    prediction=1,
                    risk_band="HIGH",
                )
            ],
            start_offset=next_offset,
        )
        query.processAllAvailable()
        assert query.lastProgress is not None
        assert int(query.lastProgress["batchId"]) > emitted_batch_id
        state_operators = query.lastProgress.get("stateOperators", [])
    finally:
        query.stop()

    dropped_counts = [
        int(operator.get("numRowsDroppedByWatermark") or 0)
        for operator in state_operators
    ]
    assert any(count > 0 for count in dropped_counts)
    assert len(captured) == 1
    emitted = captured[0][1]
    assert emitted["window_start"] == "2026-12-15T10:00:00.000+08:00"
    assert emitted["window_end"] == "2026-12-15T10:00:10.000+08:00"
    assert emitted["event_count"] == 1
    assert emitted["default_count"] == 0
    assert emitted["low_risk_count"] == 1
    assert emitted["high_risk_count"] == 0


def _window_metrics_frame(
    spark: SparkSession,
    rows: list[tuple[object, ...]] | None = None,
) -> DataFrame:
    values = rows if rows is not None else [
        (
            "2026-12-15T10:00:00.000+08:00",
            "2026-12-15T10:00:10.000+08:00",
            "v1",
            4,
            1,
            0.475,
            2,
            1,
            1,
        ),
        (
            "2026-12-15T10:00:00.000+08:00",
            "2026-12-15T10:00:10.000+08:00",
            "v2",
            1,
            1,
            0.6,
            0,
            1,
            0,
        ),
    ]
    return spark.createDataFrame(values, schema=_WINDOW_METRIC_SCHEMA)


def test_process_window_batch_skips_empty_batch_and_validates_columns(
    spark: SparkSession,
) -> None:
    assert tuple(field.name for field in fields(WindowBatchSummary)) == (
        "batch_id",
        "window_count",
        "mysql_inserted_count",
    )

    calls: list[tuple[DataFrame, MySQLConfig]] = []

    def writer(frame: DataFrame, config: MySQLConfig) -> int:
        calls.append((frame, config))
        return 0

    empty = _window_metrics_frame(spark, [])
    summary = process_window_batch(
        empty,
        5,
        mysql_config=_MYSQL_CONFIG,
        write_mysql=writer,
    )

    assert summary == WindowBatchSummary(
        batch_id=5,
        window_count=0,
        mysql_inserted_count=0,
    )
    assert calls == []

    batch = _window_metrics_frame(spark)
    invalid_frames = [
        batch.drop("high_risk_count"),
        batch.select(
            "window_end",
            "window_start",
            *[
                column
                for column in WINDOW_METRIC_COLUMNS
                if column not in {"window_start", "window_end"}
            ],
        ),
        batch.withColumn("_extra", F.lit("not-allowed")),
    ]
    for invalid in invalid_frames:
        with pytest.raises(ValueError, match="WINDOW_METRIC_COLUMNS"):
            process_window_batch(
                invalid,
                6,
                mysql_config=_MYSQL_CONFIG,
                write_mysql=writer,
            )
    assert calls == []


@pytest.mark.parametrize(
    ("returned_count", "expected_inserted"),
    [(0, 0), (1, 1), (2, 2)],
)
def test_process_window_batch_counts_windows_and_accepts_valid_insert_counts(
    spark: SparkSession,
    returned_count: int,
    expected_inserted: int,
) -> None:
    batch = _window_metrics_frame(spark)
    calls: list[tuple[DataFrame, MySQLConfig]] = []

    def writer(frame: DataFrame, config: MySQLConfig) -> int:
        calls.append((frame, config))
        return returned_count

    summary = process_window_batch(
        batch,
        7,
        mysql_config=_MYSQL_CONFIG,
        write_mysql=writer,
    )

    assert summary == WindowBatchSummary(
        batch_id=7,
        window_count=2,
        mysql_inserted_count=expected_inserted,
    )
    assert len(calls) == 1
    assert calls[0][0] is batch
    assert calls[0][1] is _MYSQL_CONFIG


@pytest.mark.parametrize(
    "invalid_return",
    [True, -1, 3, "1", None, 1.0],
    ids=["bool", "negative", "too-large", "string", "none", "float"],
)
def test_process_window_batch_rejects_invalid_mysql_insert_count(
    spark: SparkSession,
    invalid_return: object,
) -> None:
    batch = _window_metrics_frame(spark)

    with pytest.raises(RuntimeError, match="write_mysql"):
        process_window_batch(
            batch,
            8,
            mysql_config=_MYSQL_CONFIG,
            write_mysql=lambda frame, config: invalid_return,  # type: ignore[return-value]
        )
