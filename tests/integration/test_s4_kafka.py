"""Opt-in real Kafka integration test for the S4 controlled replay contract."""

from __future__ import annotations

import csv
import json
import os
import random
import re
import subprocess
import time
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from kafka import KafkaConsumer, TopicPartition
from pyspark.sql.types import DoubleType, IntegerType, StringType

from credit_default.config import PROJECT_ROOT, ReplayConfig, load_config
from credit_default.schemas import (
    FEATURE_COLUMNS,
    KAFKA_TIMESTAMP_FORMAT,
    LABEL_COLUMN,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA,
    RAW_MESSAGE_SCHEMA_VERSION,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1",
    reason="set RUN_KAFKA_INTEGRATION=1 to run against real Kafka",
)

SYNTHETIC_SEED = 20261215
SYNTHETIC_ROW_IDS = (900001, 900002)
SYNTHETIC_FEATURES = (
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.11,
        "age": 31,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 111.1,
        "MonthlyIncome": 4100.0,
        "NumberOfOpenCreditLinesAndLoans": 3,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    },
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.22,
        "age": 42,
        "NumberOfTime30-59DaysPastDueNotWorse": 1,
        "DebtRatio": 222.2,
        "MonthlyIncome": None,
        "NumberOfOpenCreditLinesAndLoans": 5,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 2,
        "NumberOfTime60-89DaysPastDueNotWorse": 1,
        "NumberOfDependents": 2,
    },
)
FORBIDDEN_MESSAGE_FIELDS = {
    "row_id",
    LABEL_COLUMN,
    "dataset_split",
    "class_weight",
    "revolving_utilization_capped",
    "debt_ratio_capped",
    "monthly_income_log",
    "total_past_due",
    "income_per_person",
    "has_income",
    "has_dependents",
}
SCHEMA_FIELDS = {field.name: field for field in RAW_MESSAGE_SCHEMA.fields}
ISO_TIMESTAMP_PATTERN = re.compile(
    r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d{3}(?:Z|[+-]\d{2}:\d{2})$"
)


def _write_synthetic_csv(path: Path) -> None:
    """Write two explicitly synthetic rows; no real cs-test.csv values are copied."""
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["", LABEL_COLUMN, *FEATURE_COLUMNS])
        for row_id, features in zip(
            SYNTHETIC_ROW_IDS,
            SYNTHETIC_FEATURES,
            strict=True,
        ):
            writer.writerow(
                [
                    row_id,
                    "",
                    *[
                        "" if features[column] is None else features[column]
                        for column in FEATURE_COLUMNS
                    ],
                ]
            )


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
    return received


def _format_kafka_timestamp(value: datetime) -> str:
    formatted = value.isoformat(timespec="milliseconds")
    if formatted.endswith("+00:00"):
        return f"{formatted[:-6]}Z"
    return formatted


def _expected_event_times(
    replay_config: ReplayConfig,
    *,
    seed: int,
    count: int,
) -> list[str]:
    rng = random.Random(seed)
    expected: list[str] = []
    for sequence in range(count):
        injected_delay = (
            replay_config.late_event_delay_seconds
            if rng.random() < replay_config.late_event_probability
            else 0
        )
        event_time = (
            replay_config.start_time
            + timedelta(milliseconds=sequence * replay_config.event_interval_ms)
            - timedelta(seconds=injected_delay)
        )
        expected.append(_format_kafka_timestamp(event_time))
    return expected


def _assert_kafka_timestamp(value: object, *, field_name: str) -> datetime:
    assert isinstance(value, str)
    assert ISO_TIMESTAMP_PATTERN.fullmatch(value), (
        f"{field_name} does not match {KAFKA_TIMESTAMP_FORMAT}: {value!r}"
    )
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    assert parsed.tzinfo is not None and parsed.utcoffset() is not None
    return parsed


def _assert_schema_value(field_name: str, value: object) -> None:
    field = SCHEMA_FIELDS[field_name]
    if value is None:
        assert field.nullable, f"{field_name} must not be null"
        return
    if isinstance(field.dataType, StringType):
        assert isinstance(value, str), f"{field_name} must be a string"
    elif isinstance(field.dataType, IntegerType):
        assert isinstance(value, int) and not isinstance(value, bool), (
            f"{field_name} must be an integer"
        )
    elif isinstance(field.dataType, DoubleType):
        assert isinstance(value, (int, float)) and not isinstance(value, bool), (
            f"{field_name} must be numeric"
        )
    else:  # pragma: no cover - contract guard
        raise AssertionError(f"unsupported schema type for {field_name}")


def test_real_kafka_replay_is_loopable_ordered_and_isolated(tmp_path: Path) -> None:
    config = load_config(config_path=PROJECT_ROOT / "configs/local.yaml")
    bootstrap_servers = config.kafka.bootstrap_servers
    raw_topic = config.kafka.raw_topic
    prediction_topic = config.kafka.prediction_topic

    synthetic_csv = tmp_path / "synthetic_s4_replay.csv"
    summary_path = tmp_path / "s4_integration_summary.json"
    _write_synthetic_csv(synthetic_csv)

    consumer = _make_consumer(bootstrap_servers)
    try:
        before_raw = _end_offsets(consumer, raw_topic)
        before_prediction = _end_offsets(consumer, prediction_topic)
        before_sum_raw = sum(before_raw.values())
        before_sum_prediction = sum(before_prediction.values())

        run_started = datetime.now().astimezone()
        completed = subprocess.run(
            [
                "bash",
                str(PROJECT_ROOT / "scripts/run_replay_producer.sh"),
                "--config",
                str(PROJECT_ROOT / "configs/local.yaml"),
                "--input-path",
                str(synthetic_csv),
                "--bootstrap-servers",
                bootstrap_servers,
                "--topic",
                raw_topic,
                "--loop",
                "--limit",
                "5",
                "--rate",
                "0",
                "--seed",
                str(SYNTHETIC_SEED),
                "--summary-path",
                str(summary_path),
            ],
            cwd=PROJECT_ROOT,
            capture_output=True,
            text=True,
            check=False,
            timeout=60,
        )
        run_finished = datetime.now().astimezone()

        assert completed.returncode == 0, (
            f"replay CLI failed with {completed.returncode}: "
            f"stdout={completed.stdout!r} stderr={completed.stderr!r}"
        )
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
        assert summary["topic"] == raw_topic
        assert summary["bootstrap_servers"] == bootstrap_servers
        assert summary["attempted"] == 5
        assert summary["succeeded"] == 5
        assert summary["failed"] == 0
        assert summary["loop"] is True
        assert summary["limit"] == 5
        assert summary["rate_per_second"] == 0.0
        assert summary["random_seed"] == SYNTHETIC_SEED
        assert summary["first_application_id"] == "cs-test-900001"
        assert summary["last_application_id"] == "cs-test-900001"
        assert set(summary["send_to_ack_latency_ms"]) == {
            "min",
            "mean",
            "p50",
            "p95",
            "p99",
            "max",
        }

        after_raw = _end_offsets(consumer, raw_topic)
        after_prediction = _end_offsets(consumer, prediction_topic)
        assert sum(after_raw.values()) - before_sum_raw == summary["succeeded"] == 5
        assert sum(after_prediction.values()) == before_sum_prediction

        records = _read_new_records(
            consumer,
            before_offsets=before_raw,
            after_offsets=after_raw,
            expected_count=int(summary["succeeded"]),
        )
    finally:
        consumer.close()

    records.sort(key=lambda record: (record.partition, record.offset))
    expected_application_ids = [
        f"cs-test-{row_id}" for row_id in (900001, 900002, 900001, 900002, 900001)
    ]
    expected_event_times = _expected_event_times(
        config.replay,
        seed=SYNTHETIC_SEED,
        count=5,
    )

    payloads = []
    for record in records:
        assert isinstance(record.key, bytes)
        assert isinstance(record.value, bytes)
        payload = json.loads(record.value.decode("utf-8"))
        assert isinstance(payload, dict)
        assert set(payload) == set(RAW_MESSAGE_COLUMNS)
        assert FORBIDDEN_MESSAGE_FIELDS.isdisjoint(payload)
        assert payload["schema_version"] == RAW_MESSAGE_SCHEMA_VERSION == "s4-v1"
        assert record.key == payload["application_id"].encode("utf-8")

        for field_name in RAW_MESSAGE_COLUMNS:
            _assert_schema_value(field_name, payload[field_name])

        event_time = _assert_kafka_timestamp(
            payload["event_time"],
            field_name="event_time",
        )
        ingest_time = _assert_kafka_timestamp(
            payload["ingest_time"],
            field_name="ingest_time",
        )
        assert run_started - timedelta(seconds=2) <= ingest_time <= (
            run_finished + timedelta(seconds=2)
        )
        assert event_time.tzinfo is not None
        payloads.append(payload)

    assert [payload["application_id"] for payload in payloads] == expected_application_ids
    assert [payload["event_time"] for payload in payloads] == expected_event_times
    assert expected_event_times == _expected_event_times(
        config.replay,
        seed=SYNTHETIC_SEED,
        count=5,
    )
