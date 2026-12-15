"""Opt-in real Kafka, MySQL, and saved-model integration test for S5."""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import sys
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient
from pyspark.ml.pipeline import PipelineModel
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StringType, StructField, StructType

from credit_default.config import PROJECT_ROOT, load_config
from credit_default.mysql_io import (
    STREAM_PREDICTIONS_TABLE,
    read_table,
)
from credit_default.prediction import load_prediction_model, predict_dataframe
from credit_default.replay import format_kafka_timestamp
from credit_default.schemas import (
    FEATURE_COLUMNS,
    KAFKA_TIMESTAMP_FORMAT,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA,
    RAW_MESSAGE_SCHEMA_VERSION,
    RISK_BANDS,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_S5_INTEGRATION") != "1",
    reason="set RUN_S5_INTEGRATION=1 to run against real Kafka and MySQL",
)

JDBC_JAR = PROJECT_ROOT / "lib" / "jdbc" / "mysql-connector-j-8.4.0.jar"
ISO_TIMESTAMP_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}(?:Z|[+-]\d{2}:\d{2})$"
)
BATCH_SUMMARY_PATTERN = re.compile(
    r"batch_id=(?P<batch_id>\d+)\s+"
    r"input_count=(?P<input_count>\d+)\s+"
    r"valid_count=(?P<valid_count>\d+)\s+"
    r"invalid_count=(?P<invalid_count>\d+)\s+"
    r"mysql_inserted_count=(?P<mysql_inserted_count>\d+)\s+"
    r"kafka_published_count=(?P<kafka_published_count>\d+)\s+"
    r"prediction_time=(?P<prediction_time>\S+)"
)
COMPLETED_STATUS_PATTERN = re.compile(
    r"application_id=(?P<application_id>\S+)\s+"
    r"stream_status=completed\s+exit_code=0"
)
FORBIDDEN_PREDICTION_FIELDS = {
    "row_id",
    "SeriousDlqin2yrs",
    *FEATURE_COLUMNS,
}
_BATCH_INPUT_SCHEMA = StructType(
    [
        StructField("row_id", StringType(), False),
        *RAW_MESSAGE_SCHEMA.fields,
    ]
)


@dataclass(frozen=True)
class _Topics:
    raw: str
    prediction: str
    smoke: str


@dataclass(frozen=True)
class _RunResult:
    returncode: int
    stdout: str
    stderr: str
    started_at: datetime
    finished_at: datetime


def _make_consumer(bootstrap_servers: str) -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
    )


def _topic_partitions(
    consumer: KafkaConsumer,
    topic: str,
    *,
    timeout_seconds: float = 20.0,
) -> list[int]:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            consumer.topics()
            partitions = consumer.partitions_for_topic(topic)
            if partitions:
                return sorted(partitions)
        except Exception as exc:  # pragma: no cover - diagnostic path
            last_error = exc
        time.sleep(0.25)
    detail = f"; last_error={last_error}" if last_error is not None else ""
    raise AssertionError(f"Kafka topic {topic!r} has no available partitions{detail}")


def _end_offsets(consumer: KafkaConsumer, topic: str) -> dict[TopicPartition, int]:
    partitions = _topic_partitions(consumer, topic)
    assignments = [TopicPartition(topic, partition) for partition in partitions]
    consumer.assign(assignments)
    offsets = consumer.end_offsets(assignments)
    return {assignment: int(offset) for assignment, offset in offsets.items()}


def _wait_for_new_offsets(
    consumer: KafkaConsumer,
    topic: str,
    *,
    before_offsets: dict[TopicPartition, int],
    expected_new: int,
    timeout_seconds: float = 20.0,
) -> dict[TopicPartition, int]:
    deadline = time.monotonic() + timeout_seconds
    last_offsets: dict[TopicPartition, int] | None = None
    while time.monotonic() < deadline:
        last_offsets = _end_offsets(consumer, topic)
        new_count = sum(last_offsets.values()) - sum(before_offsets.values())
        if new_count == expected_new:
            return last_offsets
        if new_count > expected_new:
            break
        time.sleep(0.25)
    detail = last_offsets if last_offsets is not None else before_offsets
    raise AssertionError(
        f"expected {expected_new} new records on {topic!r}; offsets={detail}"
    )


def _read_new_records(
    consumer: KafkaConsumer,
    *,
    before_offsets: dict[TopicPartition, int],
    after_offsets: dict[TopicPartition, int],
    expected_count: int,
    timeout_seconds: float = 20.0,
):
    assignments = list(before_offsets)
    consumer.assign(assignments)
    for assignment in assignments:
        consumer.seek(assignment, before_offsets[assignment])

    received = []
    seen: set[tuple[str, int, int]] = set()
    deadline = time.monotonic() + timeout_seconds
    while len(received) < expected_count and time.monotonic() < deadline:
        records_by_partition = consumer.poll(timeout_ms=500)
        for assignment, records in records_by_partition.items():
            start = before_offsets.get(assignment)
            stop = after_offsets.get(assignment)
            if start is None or stop is None:
                continue
            for record in records:
                identity = (assignment.topic, assignment.partition, record.offset)
                if identity in seen or not start <= record.offset < stop:
                    continue
                seen.add(identity)
                received.append(record)

    if len(received) != expected_count:
        raise AssertionError(
            f"expected {expected_count} new Kafka records, received {len(received)}"
        )
    received.sort(key=lambda record: (record.partition, record.offset))
    return received


def _make_topics(bootstrap_servers: str, suffix: str) -> _Topics:
    return _Topics(
        raw=f"credit-applications-s5-it-{suffix}",
        prediction=f"credit-predictions-s5-it-{suffix}",
        smoke=f"credit-applications-smoke-s5-it-{suffix}",
    )


def _create_topics(
    admin: KafkaAdminClient,
    topics: _Topics,
) -> None:
    admin.create_topics(
        {
            topics.raw: {"num_partitions": 1, "replication_factor": 1},
            topics.prediction: {"num_partitions": 1, "replication_factor": 1},
        },
        timeout_ms=15000,
        wait_for_metadata=True,
    )


def _delete_topics(admin: KafkaAdminClient, topics: list[str]) -> None:
    try:
        admin.delete_topics(topics, timeout_ms=15000)
    except Exception as exc:  # pragma: no cover - cleanup diagnostics only
        print(f"warning: Kafka integration topic cleanup failed: {type(exc).__name__}")
    finally:
        admin.close()


def _safe_output(text: str, secret: str | None) -> str:
    sanitized = text.replace(secret, "***") if secret else text
    return sanitized[-4000:]


def _init_mysql() -> None:
    completed = subprocess.run(
        ["bash", str(PROJECT_ROOT / "scripts/init_mysql.sh")],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"init_mysql.sh failed with exit code {completed.returncode}"
        )


def _mysql_query(config, sql: str) -> str:
    env = os.environ.copy()
    env["MYSQL_PWD"] = config.mysql.password
    completed = subprocess.run(
        [
            "mysql",
            "-h",
            config.mysql.host,
            "-P",
            str(config.mysql.port),
            "-u",
            config.mysql.user,
            "-N",
            "-B",
            "-e",
            sql,
            config.mysql.database,
        ],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if completed.returncode != 0:
        secret = config.mysql.password
        stderr = completed.stderr.replace(secret, "***") if secret else completed.stderr
        raise AssertionError(
            f"MySQL query failed with exit code {completed.returncode}: "
            f"{stderr[-1000:]}"
        )
    return completed.stdout.strip()


def _mysql_count(config, table_name: str) -> int:
    output = _mysql_query(config, f"SELECT COUNT(*) FROM {table_name}")
    return int(output)


def _cleanup_mysql_rows(config, application_ids: list[str]) -> None:
    assert all(re.fullmatch(r"s5-it-[0-9a-f]+-[abc]", value) for value in application_ids)
    quoted = ", ".join(f"'{value}'" for value in application_ids)
    for table_name in (
        STREAM_PREDICTIONS_TABLE,
        "stream_predictions_stage",
    ):
        try:
            _mysql_query(
                config,
                f"DELETE FROM {table_name} WHERE application_id IN ({quoted})",
            )
        except Exception as exc:  # pragma: no cover - cleanup diagnostics only
            print(f"warning: MySQL integration cleanup failed: {type(exc).__name__}")


def _run_stream_app(
    *,
    local_config_path: Path,
    checkpoint_path: Path,
    topics: _Topics,
    secret: str | None,
) -> _RunResult:
    env = os.environ.copy()
    env.update(
        {
            "SPARK_MASTER": "local[2]",
            "KAFKA_RAW_TOPIC": topics.raw,
            "KAFKA_PREDICTION_TOPIC": topics.prediction,
            "KAFKA_SMOKE_TOPIC": topics.smoke,
        }
    )
    started_at = datetime.now().astimezone()
    completed = subprocess.run(
        [
            "bash",
            str(PROJECT_ROOT / "scripts/run_stream.sh"),
            str(local_config_path),
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "earliest",
            "--once",
        ],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=240,
    )
    finished_at = datetime.now().astimezone()
    result = _RunResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
        started_at=started_at,
        finished_at=finished_at,
    )
    if result.returncode != 0:
        combined = _safe_output(
            result.stdout + "\n" + result.stderr,
            secret,
        )
        raise AssertionError(
            f"run_stream.sh failed with exit code {result.returncode}: {combined}"
        )
    if secret:
        assert secret not in result.stdout
        assert secret not in result.stderr
    assert COMPLETED_STATUS_PATTERN.search(result.stdout + "\n" + result.stderr)
    return result


def _batch_summaries(result: _RunResult) -> list[dict[str, object]]:
    combined = result.stdout + "\n" + result.stderr
    summaries: list[dict[str, object]] = []
    for match in BATCH_SUMMARY_PATTERN.finditer(combined):
        values: dict[str, object] = {}
        for key, raw_value in match.groupdict().items():
            if key == "prediction_time":
                values[key] = raw_value
            else:
                values[key] = int(raw_value)
        summaries.append(values)
    if not summaries:
        raise AssertionError("run_stream.sh output did not contain a batch summary")
    return summaries


def _summarize_counts(summaries: list[dict[str, object]]) -> dict[str, int]:
    keys = (
        "input_count",
        "valid_count",
        "invalid_count",
        "mysql_inserted_count",
        "kafka_published_count",
    )
    return {key: sum(int(summary[key]) for summary in summaries) for key in keys}


def _prediction_time_set(summaries: list[dict[str, object]]) -> set[str]:
    return {str(summary["prediction_time"]) for summary in summaries}


def _make_synthetic_events(application_ids: list[str]) -> tuple[list[dict[str, object]], dict[str, dict[str, object]]]:
    event_base = datetime(2026, 12, 15, 0, 0, 0, tzinfo=timezone(timedelta(hours=8)))
    ingest_base = datetime(2026, 12, 15, 0, 1, 0, tzinfo=timezone(timedelta(hours=8)))
    feature_rows = (
        {
            "RevolvingUtilizationOfUnsecuredLines": 0.05,
            "age": 28,
            "NumberOfTime30-59DaysPastDueNotWorse": 0,
            "DebtRatio": 50.0,
            "MonthlyIncome": None,
            "NumberOfOpenCreditLinesAndLoans": 2,
            "NumberOfTimes90DaysLate": 0,
            "NumberRealEstateLoansOrLines": 0,
            "NumberOfTime60-89DaysPastDueNotWorse": 0,
            "NumberOfDependents": 0,
        },
        {
            "RevolvingUtilizationOfUnsecuredLines": 0.88,
            "age": 55,
            "NumberOfTime30-59DaysPastDueNotWorse": 2,
            "DebtRatio": 1200.0,
            "MonthlyIncome": 6200.0,
            "NumberOfOpenCreditLinesAndLoans": 8,
            "NumberOfTimes90DaysLate": 1,
            "NumberRealEstateLoansOrLines": 2,
            "NumberOfTime60-89DaysPastDueNotWorse": 1,
            "NumberOfDependents": 3,
        },
        {
            "RevolvingUtilizationOfUnsecuredLines": 0.42,
            "age": 39,
            "NumberOfTime30-59DaysPastDueNotWorse": 0,
            "DebtRatio": 300.0,
            "MonthlyIncome": 4500.0,
            "NumberOfOpenCreditLinesAndLoans": 5,
            "NumberOfTimes90DaysLate": 0,
            "NumberRealEstateLoansOrLines": 1,
            "NumberOfTime60-89DaysPastDueNotWorse": 0,
            "NumberOfDependents": 2,
        },
    )
    events: list[dict[str, object]] = []
    by_application_id: dict[str, dict[str, object]] = {}
    for index, (application_id, features) in enumerate(
        zip(application_ids, feature_rows, strict=True)
    ):
        event = {
            "schema_version": RAW_MESSAGE_SCHEMA_VERSION,
            "application_id": application_id,
            "event_time": format_kafka_timestamp(
                event_base + timedelta(seconds=index)
            ),
            "ingest_time": format_kafka_timestamp(
                ingest_base + timedelta(seconds=index)
            ),
            **features,
        }
        ordered_event = {column: event[column] for column in RAW_MESSAGE_COLUMNS}
        events.append(ordered_event)
        by_application_id[application_id] = ordered_event
    return events, by_application_id


def _encode_event(event: dict[str, object]) -> bytes:
    return json.dumps(
        event,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _produce_raw_messages(
    producer: KafkaProducer,
    topic: str,
    events: list[dict[str, object]],
    *,
    include_invalid_json: bool = False,
) -> None:
    for event in events:
        application_id = str(event["application_id"])
        producer.send(
            topic,
            key=application_id.encode("utf-8"),
            value=_encode_event(event),
        ).get(timeout=30)
    if include_invalid_json:
        producer.send(topic, key=b"invalid-json", value=b"{not-json").get(timeout=30)
    producer.flush()


def _assert_kafka_timestamp(value: object, *, field_name: str) -> datetime:
    assert isinstance(value, str)
    assert ISO_TIMESTAMP_PATTERN.fullmatch(value), (
        f"{field_name} must match {KAFKA_TIMESTAMP_FORMAT}: {value!r}"
    )
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert parsed.tzinfo is not None and parsed.utcoffset() is not None
    return parsed


def _assert_prediction_payload(
    record,
    *,
    raw_by_application_id: dict[str, dict[str, object]],
    model_version: str,
    decision_threshold: float,
    run_result: _RunResult,
    batch_summaries: list[dict[str, object]],
) -> dict[str, object]:
    assert isinstance(record.key, bytes)
    assert isinstance(record.value, bytes)
    payload = json.loads(record.value.decode("utf-8"))
    assert isinstance(payload, dict)
    assert list(payload) == list(PREDICTION_MESSAGE_COLUMNS)
    assert set(payload).isdisjoint(FORBIDDEN_PREDICTION_FIELDS)

    application_id = payload["application_id"]
    assert isinstance(application_id, str)
    assert record.key == application_id.encode("utf-8")
    raw_event = raw_by_application_id[application_id]

    assert payload["schema_version"] == PREDICTION_MESSAGE_SCHEMA_VERSION
    assert payload["model_version"] == model_version
    assert payload["event_time"] == raw_event["event_time"]
    assert payload["ingest_time"] == raw_event["ingest_time"]
    prediction_time = _assert_kafka_timestamp(
        payload["prediction_time"],
        field_name="prediction_time",
    )
    assert run_result.started_at - timedelta(seconds=5) <= prediction_time <= (
        run_result.finished_at + timedelta(seconds=5)
    )
    assert payload["prediction_time"] in _prediction_time_set(batch_summaries)
    assert prediction_time != datetime.fromisoformat(
        str(raw_event["event_time"]).replace("Z", "+00:00")
    )

    probability = payload["probability_default"]
    assert isinstance(probability, (int, float)) and not isinstance(probability, bool)
    assert math.isfinite(float(probability))
    assert 0.0 <= float(probability) <= 1.0
    prediction = payload["prediction"]
    assert isinstance(prediction, int) and not isinstance(prediction, bool)
    expected_prediction = 1 if float(probability) >= decision_threshold else 0
    assert prediction == expected_prediction
    risk_band = payload["risk_band"]
    assert risk_band in RISK_BANDS
    expected_risk_band = (
        "LOW"
        if float(probability) < 0.20
        else "HIGH"
        if float(probability) >= decision_threshold
        else "MEDIUM"
    )
    assert risk_band == expected_risk_band
    assert (risk_band == "HIGH") == (prediction == 1)
    return payload


def _create_jdbc_spark() -> SparkSession:
    if not JDBC_JAR.is_file():
        pytest.fail(f"JDBC driver missing: {JDBC_JAR}")
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return (
        SparkSession.builder.master("local[2]")
        .appName("credit-default-s5-streaming-integration")
        .config("spark.jars", str(JDBC_JAR))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
        .getOrCreate()
    )


def _batch_prediction_rows(
    spark: SparkSession,
    events: list[dict[str, object]],
    *,
    model,
) -> dict[str, dict[str, object]]:
    rows = [
        (
            f"batch:{event['application_id']}",
            *[event[column] for column in RAW_MESSAGE_COLUMNS],
        )
        for event in events
    ]
    input_df = spark.createDataFrame(rows, schema=_BATCH_INPUT_SCHEMA)
    prediction_df = predict_dataframe(
        input_df,
        model,
        prediction_time=datetime.now().astimezone(),
    )
    assert prediction_df.columns == list(PREDICTION_MESSAGE_COLUMNS)
    return {
        str(row["application_id"]): row.asDict(recursive=True)
        for row in prediction_df.collect()
    }


def test_real_s5_streaming_chain_replay_checkpoint_and_batch_parity(
    tmp_path: Path,
) -> None:
    config = load_config(config_path=PROJECT_ROOT / "configs" / "local.yaml")
    if not config.model.output_dir.is_dir():
        pytest.fail(f"saved model directory missing: {config.model.output_dir}")

    _init_mysql()

    suffix = uuid.uuid4().hex[:12]
    application_ids = [f"s5-it-{suffix}-{name}" for name in ("a", "b", "c")]
    events, raw_by_application_id = _make_synthetic_events(application_ids)
    topics = _make_topics(config.kafka.bootstrap_servers, suffix)
    checkpoint_one = tmp_path / "checkpoint-one"
    checkpoint_two = tmp_path / "checkpoint-two"

    admin = KafkaAdminClient(
        bootstrap_servers=config.kafka.bootstrap_servers,
        client_id=f"s5-it-admin-{suffix}",
        request_timeout_ms=15000,
    )
    producer = KafkaProducer(
        bootstrap_servers=config.kafka.bootstrap_servers,
        acks="all",
        linger_ms=0,
        retries=3,
        request_timeout_ms=30000,
        client_id=f"s5-it-producer-{suffix}",
    )
    consumer = _make_consumer(config.kafka.bootstrap_servers)
    spark: SparkSession | None = None
    topics_created = False
    table_ready = False
    try:
        _create_topics(admin, topics)
        topics_created = True
        table_ready = True
        before_prediction = _end_offsets(consumer, topics.prediction)

        # Run A: two unique valid events plus one malformed JSON event.
        mysql_before = _mysql_count(config, STREAM_PREDICTIONS_TABLE)
        started_a = _end_offsets(consumer, topics.prediction)
        _produce_raw_messages(
            producer,
            topics.raw,
            events[:2],
            include_invalid_json=True,
        )
        run_a = _run_stream_app(
            local_config_path=PROJECT_ROOT / "configs" / "local.yaml",
            checkpoint_path=checkpoint_one,
            topics=topics,
            secret=config.mysql.password,
        )
        summaries_a = _batch_summaries(run_a)
        counts_a = _summarize_counts(summaries_a)
        assert counts_a == {
            "input_count": 3,
            "valid_count": 2,
            "invalid_count": 1,
            "mysql_inserted_count": 2,
            "kafka_published_count": 2,
        }
        assert _mysql_count(config, STREAM_PREDICTIONS_TABLE) - mysql_before == 2
        after_a = _wait_for_new_offsets(
            consumer,
            topics.prediction,
            before_offsets=started_a,
            expected_new=2,
        )
        records_a = _read_new_records(
            consumer,
            before_offsets=started_a,
            after_offsets=after_a,
            expected_count=2,
        )
        payloads_a = [
            _assert_prediction_payload(
                record,
                raw_by_application_id=raw_by_application_id,
                model_version=config.model.model_version,
                decision_threshold=0.67,
                run_result=run_a,
                batch_summaries=summaries_a,
            )
            for record in records_a
        ]
        assert {payload["application_id"] for payload in payloads_a} == set(
            application_ids[:2]
        )

        # Run B: same checkpoint, one newly appended offset only.
        mysql_before = _mysql_count(config, STREAM_PREDICTIONS_TABLE)
        _produce_raw_messages(producer, topics.raw, events[2:3])
        run_b = _run_stream_app(
            local_config_path=PROJECT_ROOT / "configs" / "local.yaml",
            checkpoint_path=checkpoint_one,
            topics=topics,
            secret=config.mysql.password,
        )
        summaries_b = _batch_summaries(run_b)
        counts_b = _summarize_counts(summaries_b)
        assert counts_b == {
            "input_count": 1,
            "valid_count": 1,
            "invalid_count": 0,
            "mysql_inserted_count": 1,
            "kafka_published_count": 1,
        }
        assert _mysql_count(config, STREAM_PREDICTIONS_TABLE) - mysql_before == 1
        after_b = _wait_for_new_offsets(
            consumer,
            topics.prediction,
            before_offsets=after_a,
            expected_new=1,
        )
        records_b = _read_new_records(
            consumer,
            before_offsets=after_a,
            after_offsets=after_b,
            expected_count=1,
        )
        payloads_b = [
            _assert_prediction_payload(
                record,
                raw_by_application_id=raw_by_application_id,
                model_version=config.model.model_version,
                decision_threshold=0.67,
                run_result=run_b,
                batch_summaries=summaries_b,
            )
            for record in records_b
        ]
        assert payloads_b[0]["application_id"] == application_ids[2]

        # Run C: append duplicate A/B, use a new checkpoint to replay the whole
        # raw topic. MySQL must stay unchanged while Kafka receives every valid
        # prediction again (at-least-once), including the duplicates.
        mysql_before = _mysql_count(config, STREAM_PREDICTIONS_TABLE)
        _produce_raw_messages(producer, topics.raw, events[:2])
        run_c = _run_stream_app(
            local_config_path=PROJECT_ROOT / "configs" / "local.yaml",
            checkpoint_path=checkpoint_two,
            topics=topics,
            secret=config.mysql.password,
        )
        summaries_c = _batch_summaries(run_c)
        counts_c = _summarize_counts(summaries_c)
        assert counts_c == {
            "input_count": 6,
            "valid_count": 5,
            "invalid_count": 1,
            "mysql_inserted_count": 0,
            "kafka_published_count": 5,
        }
        assert _mysql_count(config, STREAM_PREDICTIONS_TABLE) == mysql_before
        after_c = _wait_for_new_offsets(
            consumer,
            topics.prediction,
            before_offsets=after_b,
            expected_new=5,
        )
        records_c = _read_new_records(
            consumer,
            before_offsets=after_b,
            after_offsets=after_c,
            expected_count=5,
        )
        payloads_c = [
            _assert_prediction_payload(
                record,
                raw_by_application_id=raw_by_application_id,
                model_version=config.model.model_version,
                decision_threshold=0.67,
                run_result=run_c,
                batch_summaries=summaries_c,
            )
            for record in records_c
        ]
        assert set(payload["application_id"] for payload in payloads_c) == set(
            application_ids
        )

        all_payloads = payloads_a + payloads_b + payloads_c
        assert len(all_payloads) == 8

        spark = _create_jdbc_spark()
        model = load_prediction_model(
            config.model.output_dir,
            config.model.model_version,
        )
        assert isinstance(model.pipeline, PipelineModel)
        batch_by_application_id = _batch_prediction_rows(
            spark,
            events,
            model=model,
        )

        max_probability_diff = 0.0
        for payload in all_payloads:
            application_id = str(payload["application_id"])
            expected = batch_by_application_id[application_id]
            assert payload["prediction"] == expected["prediction"]
            assert payload["risk_band"] == expected["risk_band"]
            probability_diff = abs(
                float(payload["probability_default"])
                - float(expected["probability_default"])
            )
            max_probability_diff = max(max_probability_diff, probability_diff)
        assert max_probability_diff <= 1e-6

        readback = read_table(spark, STREAM_PREDICTIONS_TABLE, config.mysql)
        assert readback.columns == list(PREDICTION_MESSAGE_COLUMNS)
        mysql_rows = {
            str(row["application_id"]): row.asDict(recursive=True)
            for row in readback.filter(
                F.col("application_id").isin(application_ids)
            ).collect()
        }
        assert set(mysql_rows) == set(application_ids)

        stream_times_by_id: dict[str, set[str]] = {
            application_id: set() for application_id in application_ids
        }
        for payload in all_payloads:
            stream_times_by_id[str(payload["application_id"])].add(
                str(payload["prediction_time"])
            )

        for application_id, expected in batch_by_application_id.items():
            mysql_row = mysql_rows[application_id]
            assert mysql_row["schema_version"] == PREDICTION_MESSAGE_SCHEMA_VERSION
            assert mysql_row["model_version"] == config.model.model_version
            assert mysql_row["event_time"] == expected["event_time"]
            assert mysql_row["ingest_time"] == expected["ingest_time"]
            assert mysql_row["prediction"] == expected["prediction"]
            assert mysql_row["risk_band"] == expected["risk_band"]
            assert abs(
                float(mysql_row["probability_default"])
                - float(expected["probability_default"])
            ) <= 1e-6
            assert _assert_kafka_timestamp(
                mysql_row["prediction_time"],
                field_name="prediction_time",
            )
            assert mysql_row["prediction_time"] in stream_times_by_id[application_id]

        # A lost checkpoint replay must not have changed the first committed row.
        assert _mysql_count(config, STREAM_PREDICTIONS_TABLE) == mysql_before

    finally:
        if spark is not None:
            spark.stop()
        consumer.close()
        producer.close(timeout=10)
        if topics_created:
            _delete_topics(admin, [topics.raw, topics.prediction])
        else:
            admin.close()
        if table_ready:
            _cleanup_mysql_rows(config, application_ids)
