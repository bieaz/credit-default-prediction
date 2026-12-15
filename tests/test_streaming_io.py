from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any

import pytest
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession, functions as F
from pyspark.sql.types import (
    BinaryType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

import credit_default.streaming_io as streaming_io
from credit_default.config import KafkaConfig, MySQLConfig
from credit_default.features import MODEL_FEATURE_COLUMNS
from credit_default.prediction import LoadedPredictionModel, predict_dataframe
from credit_default.schemas import (
    FEATURE_COLUMNS,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA_VERSION,
)

_MODEL_VERSION = "s5-stream-test"
_THRESHOLD = 0.67
_PREDICTION_TIME = datetime(
    2026,
    12,
    15,
    10,
    30,
    0,
    123000,
    tzinfo=timezone(timedelta(hours=8)),
)
_PREDICTION_TIME_TEXT = "2026-12-15T10:30:00.123+08:00"
_EVENT_TIME = "2026-12-15T10:00:00.000+08:00"
_INGEST_TIME = "2026-12-15T10:01:00.000+08:00"

_KAFKA_SOURCE_SCHEMA = StructType(
    [
        StructField("key", BinaryType(), True),
        StructField("value", BinaryType(), True),
        StructField("topic", StringType(), False),
        StructField("partition", IntegerType(), False),
        StructField("offset", LongType(), False),
    ]
)


class _AgeProbabilityPipeline:
    def __init__(self) -> None:
        self.transform_calls = 0

    def transform(self, frame: DataFrame) -> DataFrame:
        self.transform_calls += 1
        age = F.col("age")
        probability = (
            F.when(age.isNull(), F.lit(0.35))
            .when(age < 30, F.lit(0.15))
            .when(age < 35, F.lit(0.30))
            .when(age < 40, F.lit(0.67))
            .otherwise(F.lit(0.85))
        )
        prepared = frame.withColumn(
            "_test_negative_probability", F.lit(1.0) - probability
        ).withColumn("_test_positive_probability", probability)
        return VectorAssembler(
            inputCols=["_test_negative_probability", "_test_positive_probability"],
            outputCol="probability",
        ).transform(prepared)


def _model() -> LoadedPredictionModel:
    return LoadedPredictionModel(
        pipeline=_AgeProbabilityPipeline(),  # type: ignore[arg-type]
        model_version=_MODEL_VERSION,
        decision_threshold=_THRESHOLD,
        feature_columns=MODEL_FEATURE_COLUMNS,
    )


def _app_config() -> Any:
    return SimpleNamespace(
        mysql=MySQLConfig(
            host="127.0.0.1",
            port=3306,
            database="credit_default",
            user="credit_user",
            password="",
        ),
        kafka=KafkaConfig(
            bootstrap_servers="127.0.0.1:9092",
            raw_topic="credit_applications",
            prediction_topic="credit_predictions",
            smoke_topic="credit_applications_smoke",
        ),
    )


def _raw_event(
    *,
    application_id: str = "cs-test-1",
    age: int | None = 35,
    monthly_income: float | None = 5000.0,
) -> dict[str, object]:
    return {
        "schema_version": RAW_MESSAGE_SCHEMA_VERSION,
        "application_id": application_id,
        "event_time": _EVENT_TIME,
        "ingest_time": _INGEST_TIME,
        "RevolvingUtilizationOfUnsecuredLines": 0.45,
        "age": age,
        "NumberOfTime30-59DaysPastDueNotWorse": 1,
        "DebtRatio": 500.0,
        "MonthlyIncome": monthly_income,
        "NumberOfOpenCreditLinesAndLoans": 4,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    }


def _encode_value(value: object) -> bytes | str | None:
    if isinstance(value, dict):
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode(
            "utf-8"
        )
    if isinstance(value, str):
        return value.encode("utf-8")
    if isinstance(value, bytes) or value is None:
        return value
    raise TypeError(f"unsupported test value: {type(value)!r}")


def _kafka_row(
    value: object,
    *,
    topic: str = "credit_applications",
    partition: int = 0,
    offset: int = 0,
) -> tuple[bytes | None, bytes | str | None, str, int, int]:
    return (None, _encode_value(value), topic, partition, offset)


def _kafka_frame(
    spark: SparkSession,
    values: list[object],
    *,
    topic: str = "credit_applications",
    partition: int = 0,
    start_offset: int = 0,
) -> DataFrame:
    rows = [
        _kafka_row(
            value,
            topic=topic,
            partition=partition,
            offset=start_offset + index,
        )
        for index, value in enumerate(values)
    ]
    return spark.createDataFrame(rows, schema=_KAFKA_SOURCE_SCHEMA)


def _prediction_row(
    *,
    application_id: str = "cs-test-1",
    probability_default: float = 0.73,
    prediction: int = 1,
    risk_band: str = "HIGH",
) -> tuple[object, ...]:
    return (
        PREDICTION_MESSAGE_SCHEMA_VERSION,
        application_id,
        _EVENT_TIME,
        _INGEST_TIME,
        _PREDICTION_TIME_TEXT,
        probability_default,
        prediction,
        risk_band,
        _MODEL_VERSION,
    )


def _predictions_frame(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [_prediction_row()],
        schema=PREDICTION_MESSAGE_SCHEMA,
    )


def test_decode_raw_messages_decodes_valid_payload_and_coordinates(
    spark: SparkSession,
) -> None:
    explicit_null = _raw_event(application_id="cs-test-null", monthly_income=None)
    missing_feature = _raw_event(application_id="cs-test-missing")
    missing_feature.pop("MonthlyIncome")
    frame = spark.createDataFrame(
        [
            _kafka_row(
                explicit_null,
                topic="credit_applications",
                partition=2,
                offset=17,
            ),
            _kafka_row(
                missing_feature,
                topic="credit_applications",
                partition=2,
                offset=18,
            ),
        ],
        schema=_KAFKA_SOURCE_SCHEMA,
    )

    decoded = streaming_io.decode_raw_messages(frame)
    rows = decoded.orderBy("offset").collect()

    assert decoded.columns == [
        "row_id",
        "topic",
        "partition",
        "offset",
        *RAW_MESSAGE_COLUMNS,
        "is_valid",
    ]
    assert [row.row_id for row in rows] == [
        "credit_applications:2:17",
        "credit_applications:2:18",
    ]
    assert [row.topic for row in rows] == ["credit_applications"] * 2
    assert [row.partition for row in rows] == [2, 2]
    assert [row.offset for row in rows] == [17, 18]
    assert all(row.is_valid for row in rows)
    assert rows[0].event_time == _EVENT_TIME
    assert rows[0].ingest_time == _INGEST_TIME
    assert rows[0].MonthlyIncome is None
    assert rows[1].MonthlyIncome is None
    assert decoded.schema["partition"].dataType == IntegerType()
    assert decoded.schema["offset"].dataType == LongType()


def test_decode_raw_messages_marks_malformed_and_invalid_envelopes_invalid(
    spark: SparkSession,
) -> None:
    wrong_version = _raw_event()
    wrong_version["schema_version"] = "s4-v0"
    missing_version = _raw_event()
    missing_version.pop("schema_version")
    missing_application_id = _raw_event()
    missing_application_id.pop("application_id")
    blank_application_id = _raw_event()
    blank_application_id["application_id"] = "   "
    missing_event_time = _raw_event()
    missing_event_time.pop("event_time")
    missing_ingest_time = _raw_event()
    missing_ingest_time.pop("ingest_time")

    values: list[object] = [
        b"{broken",
        b"",
        b"   ",
        None,
        wrong_version,
        missing_version,
        missing_application_id,
        blank_application_id,
        missing_event_time,
        missing_ingest_time,
    ]
    decoded = streaming_io.decode_raw_messages(_kafka_frame(spark, values))
    rows = decoded.orderBy("offset").collect()

    assert len(rows) == len(values)
    assert [row.is_valid for row in rows] == [False] * len(values)


@pytest.mark.parametrize(
    ("field_name", "invalid_value"),
    [
        ("event_time", "2026-12-15T10:00:00+08:00"),
        ("event_time", "2026-12-15T10:00:00.000+0800"),
        ("event_time", "2026-02-30T10:00:00.000+08:00"),
        ("ingest_time", "not-a-timestamp"),
    ],
)
def test_decode_raw_messages_rejects_values_not_matching_kafka_timestamp_format(
    spark: SparkSession,
    field_name: str,
    invalid_value: str,
) -> None:
    event = _raw_event()
    event[field_name] = invalid_value

    decoded = streaming_io.decode_raw_messages(_kafka_frame(spark, [event]))

    assert decoded.collect()[0].is_valid is False


def test_decode_raw_messages_accepts_z_and_offset_timestamps(
    spark: SparkSession,
) -> None:
    zulu = _raw_event(application_id="cs-test-z")
    zulu["event_time"] = "2026-12-15T02:00:00.000Z"
    zulu["ingest_time"] = "2026-12-15T02:01:00.000Z"
    offset = _raw_event(application_id="cs-test-offset")
    offset["event_time"] = "2026-12-15T10:00:00.000-05:00"
    offset["ingest_time"] = "2026-12-15T10:01:00.000-05:00"

    decoded = streaming_io.decode_raw_messages(_kafka_frame(spark, [zulu, offset]))
    rows = decoded.orderBy("offset").collect()

    assert [row.is_valid for row in rows] == [True, True]
    assert rows[0].event_time == "2026-12-15T02:00:00.000Z"
    assert rows[1].ingest_time == "2026-12-15T10:01:00.000-05:00"


@pytest.mark.parametrize("missing_column", ["value", "topic", "partition", "offset"])
def test_decode_raw_messages_requires_kafka_source_columns(
    spark: SparkSession,
    missing_column: str,
) -> None:
    frame = _kafka_frame(spark, [_raw_event()]).drop(missing_column)

    with pytest.raises(ValueError, match=missing_column):
        streaming_io.decode_raw_messages(frame)


def test_process_micro_batch_filters_invalid_rows_and_writes_before_publish(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    null_feature = _raw_event(application_id="cs-test-low", age=25, monthly_income=None)
    missing_feature = _raw_event(application_id="cs-test-high", age=35)
    missing_feature.pop("MonthlyIncome")
    wrong_version = _raw_event(application_id="cs-test-version")
    wrong_version["schema_version"] = "s4-v0"
    invalid_time = _raw_event(application_id="cs-test-time")
    invalid_time["event_time"] = "2026-12-15T10:00:00+08:00"
    batch_df = _kafka_frame(
        spark,
        [null_feature, b"{broken", missing_feature, wrong_version, invalid_time],
        start_offset=100,
    )
    clock_calls: list[datetime] = []

    def fixed_clock() -> datetime:
        clock_calls.append(_PREDICTION_TIME)
        return _PREDICTION_TIME

    monkeypatch.setattr(streaming_io, "_current_aware_datetime", fixed_clock)

    config = _app_config()
    calls: list[str] = []
    captured: dict[str, Any] = {}
    model = _model()

    def write_mysql(frame: DataFrame, mysql_config: MySQLConfig) -> int:
        calls.append("mysql")
        captured["mysql_columns"] = frame.columns
        captured["mysql_rows"] = [
            row.asDict() for row in frame.orderBy("application_id").collect()
        ]
        captured["mysql_config"] = mysql_config
        return 1

    def publish_predictions(frame: DataFrame, kafka_config: KafkaConfig) -> int:
        calls.append("kafka")
        captured["kafka_columns"] = frame.columns
        captured["kafka_rows"] = [
            row.asDict() for row in frame.orderBy("application_id").collect()
        ]
        captured["kafka_config"] = kafka_config
        return 2

    summary = streaming_io.process_micro_batch(
        batch_df,
        17,
        model=model,
        config=config,
        write_mysql=write_mysql,
        publish_predictions=publish_predictions,
    )

    assert calls == ["mysql", "kafka"]
    assert clock_calls == [_PREDICTION_TIME]
    assert summary == streaming_io.BatchSummary(
        batch_id=17,
        input_count=5,
        valid_count=2,
        invalid_count=3,
        mysql_inserted_count=1,
        kafka_published_count=2,
        prediction_time=_PREDICTION_TIME_TEXT,
    )
    assert captured["mysql_columns"] == list(PREDICTION_MESSAGE_COLUMNS)
    assert captured["kafka_columns"] == list(PREDICTION_MESSAGE_COLUMNS)
    assert captured["mysql_config"] is config.mysql
    assert captured["kafka_config"] is config.kafka
    assert captured["mysql_rows"] == captured["kafka_rows"]
    published_by_id = {
        row["application_id"]: row for row in captured["kafka_rows"]
    }
    assert set(published_by_id) == {"cs-test-low", "cs-test-high"}
    assert published_by_id["cs-test-low"]["prediction"] == 0
    assert published_by_id["cs-test-low"]["risk_band"] == "LOW"
    assert published_by_id["cs-test-high"]["prediction"] == 1
    assert published_by_id["cs-test-high"]["risk_band"] == "HIGH"
    assert published_by_id["cs-test-high"]["probability_default"] == pytest.approx(
        0.67
    )
    for row in captured["kafka_rows"]:
        assert row["schema_version"] == PREDICTION_MESSAGE_SCHEMA_VERSION
        assert row["model_version"] == _MODEL_VERSION
        assert row["prediction_time"] == _PREDICTION_TIME_TEXT
    assert model.pipeline.transform_calls == 1  # type: ignore[attr-defined]


def test_process_micro_batch_handles_empty_batch_without_external_calls(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        streaming_io,
        "_current_aware_datetime",
        lambda: _PREDICTION_TIME,
    )
    empty = spark.createDataFrame([], schema=_KAFKA_SOURCE_SCHEMA)
    called: list[str] = []

    def fail_write_mysql(frame: DataFrame, config: MySQLConfig) -> int:
        called.append("mysql")
        raise AssertionError("write_mysql must not be called for an empty batch")

    def fail_publish(frame: DataFrame, config: KafkaConfig) -> int:
        called.append("kafka")
        raise AssertionError("publish_predictions must not be called for an empty batch")

    summary = streaming_io.process_micro_batch(
        empty,
        0,
        model=_model(),
        config=_app_config(),
        write_mysql=fail_write_mysql,
        publish_predictions=fail_publish,
    )

    assert called == []
    assert summary == streaming_io.BatchSummary(
        batch_id=0,
        input_count=0,
        valid_count=0,
        invalid_count=0,
        mysql_inserted_count=0,
        kafka_published_count=0,
        prediction_time=_PREDICTION_TIME_TEXT,
    )


def test_process_micro_batch_does_not_publish_when_mysql_write_fails(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        streaming_io,
        "_current_aware_datetime",
        lambda: _PREDICTION_TIME,
    )
    batch_df = _kafka_frame(spark, [_raw_event()])
    calls: list[str] = []

    def failing_write_mysql(frame: DataFrame, config: MySQLConfig) -> int:
        calls.append("mysql")
        raise RuntimeError("mysql unavailable")

    def publish_predictions(frame: DataFrame, config: KafkaConfig) -> int:
        calls.append("kafka")
        return 1

    with pytest.raises(RuntimeError, match="mysql unavailable"):
        streaming_io.process_micro_batch(
            batch_df,
            1,
            model=_model(),
            config=_app_config(),
            write_mysql=failing_write_mysql,
            publish_predictions=publish_predictions,
        )

    assert calls == ["mysql"]


def test_process_micro_batch_propagates_publish_failure(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        streaming_io,
        "_current_aware_datetime",
        lambda: _PREDICTION_TIME,
    )
    batch_df = _kafka_frame(spark, [_raw_event()])
    calls: list[str] = []

    def write_mysql(frame: DataFrame, config: MySQLConfig) -> int:
        calls.append("mysql")
        return 1

    def failing_publish(frame: DataFrame, config: KafkaConfig) -> int:
        calls.append("kafka")
        raise RuntimeError("kafka unavailable")

    with pytest.raises(RuntimeError, match="kafka unavailable"):
        streaming_io.process_micro_batch(
            batch_df,
            2,
            model=_model(),
            config=_app_config(),
            write_mysql=write_mysql,
            publish_predictions=failing_publish,
        )

    assert calls == ["mysql", "kafka"]


def test_process_micro_batch_requires_all_valid_predictions_to_be_published(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        streaming_io,
        "_current_aware_datetime",
        lambda: _PREDICTION_TIME,
    )
    batch_df = _kafka_frame(spark, [_raw_event()])

    with pytest.raises(RuntimeError, match="publish"):
        streaming_io.process_micro_batch(
            batch_df,
            3,
            model=_model(),
            config=_app_config(),
            write_mysql=lambda frame, config: 1,
            publish_predictions=lambda frame, config: 0,
        )


def test_process_micro_batch_matches_batch_predict_dataframe(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        streaming_io,
        "_current_aware_datetime",
        lambda: _PREDICTION_TIME,
    )
    events = [
        _raw_event(application_id="cs-test-25", age=25, monthly_income=None),
        _raw_event(application_id="cs-test-32", age=32),
        _raw_event(application_id="cs-test-35", age=35),
        _raw_event(application_id="cs-test-45", age=45, monthly_income=None),
    ]
    batch_df = _kafka_frame(spark, events)
    model = _model()
    published: dict[str, list[dict[str, Any]]] = {}

    def publish_predictions(frame: DataFrame, config: KafkaConfig) -> int:
        rows = frame.orderBy("application_id").collect()
        published["rows"] = [row.asDict() for row in rows]
        return len(rows)

    streaming_io.process_micro_batch(
        batch_df,
        4,
        model=model,
        config=_app_config(),
        write_mysql=lambda frame, config: len(events),
        publish_predictions=publish_predictions,
    )

    decoded = streaming_io.decode_raw_messages(batch_df)
    valid_raw = decoded.filter(F.col("is_valid")).select(
        "row_id", *RAW_MESSAGE_COLUMNS
    )
    batch_rows = [
        row.asDict()
        for row in predict_dataframe(
            valid_raw,
            _model(),
            prediction_time=_PREDICTION_TIME,
        )
        .orderBy("application_id")
        .collect()
    ]
    streamed_rows = published["rows"]

    assert [row["application_id"] for row in streamed_rows] == [
        row["application_id"] for row in batch_rows
    ]
    assert {
        row["application_id"]: row["prediction"] for row in streamed_rows
    } == {row["application_id"]: row["prediction"] for row in batch_rows}
    assert {
        row["application_id"]: row["risk_band"] for row in streamed_rows
    } == {row["application_id"]: row["risk_band"] for row in batch_rows}
    assert {
        row["risk_band"] for row in streamed_rows
    } >= {"LOW", "MEDIUM", "HIGH"}
    max_probability_error = max(
        abs(left["probability_default"] - right["probability_default"])
        for left, right in zip(streamed_rows, batch_rows, strict=True)
    )
    assert max_probability_error <= 1e-6


def test_build_prediction_kafka_records_preserves_payload_order_and_utf8_key(
    spark: SparkSession,
) -> None:
    prediction = _prediction_row(application_id="cs-test-测试")
    predictions = spark.createDataFrame(
        [prediction],
        schema=PREDICTION_MESSAGE_SCHEMA,
    )

    records = streaming_io.build_prediction_kafka_records(
        predictions,
        "credit_predictions",
    )
    rows = records.collect()

    assert records.columns == ["topic", "key", "value"]
    assert len(rows) == 1
    assert rows[0].topic == "credit_predictions"
    assert rows[0].key == "cs-test-测试".encode("utf-8")
    assert isinstance(rows[0].value, (bytes, bytearray))
    pairs = json.loads(
        rows[0].value.decode("utf-8"),
        object_pairs_hook=list,
    )
    assert [key for key, _ in pairs] == list(PREDICTION_MESSAGE_COLUMNS)
    payload = dict(pairs)
    assert payload["application_id"] == "cs-test-测试"
    assert payload["probability_default"] == pytest.approx(0.73)
    assert payload["prediction"] == 1
    assert payload["risk_band"] == "HIGH"


def test_build_prediction_kafka_records_requires_exact_contract_columns(
    spark: SparkSession,
) -> None:
    predictions = _predictions_frame(spark)
    missing = predictions.drop("model_version")
    reordered = predictions.select(
        "application_id",
        *[
            column
            for column in PREDICTION_MESSAGE_COLUMNS
            if column != "application_id"
        ],
    )
    extra = predictions.withColumn("_debug", F.lit("must-not-leak"))

    for invalid in (missing, reordered, extra):
        with pytest.raises(ValueError, match="PREDICTION_MESSAGE_COLUMNS"):
            streaming_io.build_prediction_kafka_records(
                invalid,
                "credit_predictions",
            )


def test_publish_prediction_messages_writes_non_empty_records_to_kafka(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    predictions = _predictions_frame(spark)
    kafka_config = _app_config().kafka
    captured: dict[str, Any] = {}

    def fake_write(records: DataFrame, config: KafkaConfig) -> None:
        captured["columns"] = records.columns
        captured["rows"] = records.collect()
        captured["config"] = config

    monkeypatch.setattr(streaming_io, "_write_kafka_records", fake_write)

    published = streaming_io.publish_prediction_messages(predictions, kafka_config)

    assert published == 1
    assert captured["columns"] == ["topic", "key", "value"]
    assert captured["config"] is kafka_config
    assert captured["rows"][0].key == b"cs-test-1"


def test_publish_prediction_messages_skips_empty_batches(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty = spark.createDataFrame([], schema=PREDICTION_MESSAGE_SCHEMA)
    called: list[DataFrame] = []

    def fake_write(records: DataFrame, config: KafkaConfig) -> None:
        called.append(records)

    monkeypatch.setattr(streaming_io, "_write_kafka_records", fake_write)

    assert streaming_io.publish_prediction_messages(empty, _app_config().kafka) == 0
    assert called == []


def test_write_kafka_records_uses_configured_bootstrap_servers() -> None:
    calls: list[tuple[object, ...]] = []

    class FakeWriter:
        def format(self, source: str) -> FakeWriter:
            calls.append(("format", source))
            return self

        def option(self, key: str, value: str) -> FakeWriter:
            calls.append(("option", key, value))
            return self

        def save(self) -> None:
            calls.append(("save",))

    class FakeDataFrame:
        write = FakeWriter()

    kafka_config = KafkaConfig(bootstrap_servers="broker-one:9092")

    streaming_io._write_kafka_records(FakeDataFrame(), kafka_config)  # type: ignore[arg-type]

    assert calls == [
        ("format", "kafka"),
        ("option", "kafka.bootstrap.servers", "broker-one:9092"),
        ("save",),
    ]
