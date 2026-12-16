"""Opt-in real Kafka, MySQL, checkpoint, and parameter integration test for S6."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

import pytest
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient

from credit_default.config import PROJECT_ROOT, MySQLConfig, load_config
from credit_default.mysql_io import (
    STREAM_WINDOW_METRICS_STAGE_TABLE,
    STREAM_WINDOW_METRICS_TABLE,
)
from credit_default.replay import format_kafka_timestamp
from credit_default.schemas import (
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_S6_INTEGRATION") != "1",
    reason="set RUN_S6_INTEGRATION=1 to run against real Kafka and MySQL",
)

SHANGHAI_TZ = timezone(timedelta(hours=8))
MAIN_WINDOW_DURATION = "10 seconds"
MAIN_WATERMARK_DELAY = "20 seconds"
ALT_WINDOW_DURATION = "5 seconds"
ALT_WATERMARK_DELAY = "10 seconds"
BATCH_SUMMARY_PATTERN = re.compile(
    r"batch_id=(?P<batch_id>\d+)\s+"
    r"window_count=(?P<window_count>\d+)\s+"
    r"mysql_inserted_count=(?P<mysql_inserted_count>\d+)"
)
COMPLETED_STATUS_PATTERN = re.compile(
    r"application_id=(?P<application_id>\S+)\s+"
    r"stream_status=completed\s+exit_code=0"
)
PROGRESS_PATTERN = re.compile(
    r"window_progress batch_id=(?P<batch_id>\d+)\s+"
    r"numInputRows=(?P<input_rows>\d+)\s+"
    r"stateOperators=\[(?P<operators>.*?)\]"
)
STATE_OPERATOR_PATTERN = re.compile(
    r"(?P<name>[^:;=]+):"
    r"numRowsTotal=(?P<total>\d+):"
    r"numRowsDroppedByWatermark=(?P<dropped>\d+)"
)


@dataclass(frozen=True)
class _Topics:
    main_prediction: str
    replay_prediction: str
    alternate_prediction: str
    unused_raw: str
    unused_smoke: str


@dataclass(frozen=True)
class _RunResult:
    returncode: int
    stdout: str
    stderr: str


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


def _wait_for_topic_rows(
    consumer: KafkaConsumer,
    topic: str,
    *,
    expected_rows: int,
    timeout_seconds: float = 20.0,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    last_total: int | None = None
    while time.monotonic() < deadline:
        last_total = sum(_end_offsets(consumer, topic).values())
        if last_total == expected_rows:
            return
        if last_total > expected_rows:
            break
        time.sleep(0.25)
    raise AssertionError(
        f"expected {expected_rows} Kafka rows on {topic!r}; observed={last_total}"
    )


def _make_topics(suffix: str) -> _Topics:
    return _Topics(
        main_prediction=f"credit-predictions-s6-it-{suffix}",
        replay_prediction=f"credit-predictions-s6-replay-it-{suffix}",
        alternate_prediction=f"credit-predictions-s6-alt-it-{suffix}",
        unused_raw=f"credit-applications-s6-it-{suffix}",
        unused_smoke=f"credit-applications-smoke-s6-it-{suffix}",
    )


def _create_topics(admin: KafkaAdminClient, topic_names: list[str]) -> None:
    admin.create_topics(
        {
            topic_name: {"num_partitions": 1, "replication_factor": 1}
            for topic_name in topic_names
        },
        timeout_ms=15000,
        wait_for_metadata=True,
    )


def _delete_topics(admin: KafkaAdminClient, topic_names: list[str]) -> None:
    try:
        if topic_names:
            admin.delete_topics(topic_names, timeout_ms=15000)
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


def _mysql_query(config: MySQLConfig, sql: str) -> str:
    env = os.environ.copy()
    env["MYSQL_PWD"] = config.password
    completed = subprocess.run(
        [
            "mysql",
            "-h",
            config.host,
            "-P",
            str(config.port),
            "-u",
            config.user,
            "-N",
            "-B",
            "-e",
            sql,
            config.database,
        ],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    if completed.returncode != 0:
        stderr = (
            completed.stderr.replace(config.password, "***")
            if config.password
            else completed.stderr
        )
        raise AssertionError(
            f"MySQL query failed with exit code {completed.returncode}: "
            f"{stderr[-1000:]}"
        )
    return completed.stdout.strip()


def _mysql_window_count(config: MySQLConfig, model_version: str) -> int:
    assert re.fullmatch(r"s6-it-[0-9a-f]+", model_version)
    output = _mysql_query(
        config,
        f"SELECT COUNT(*) FROM {STREAM_WINDOW_METRICS_TABLE} "
        f"WHERE model_version = '{model_version}'",
    )
    return int(output)


def _mysql_window_rows(
    config: MySQLConfig,
    model_version: str,
) -> list[tuple[Any, ...]]:
    assert re.fullmatch(r"s6-it-[0-9a-f]+", model_version)
    output = _mysql_query(
        config,
        "SELECT window_start, window_end, event_count, default_count, "
        "avg_probability_default, low_risk_count, medium_risk_count, "
        f"high_risk_count FROM {STREAM_WINDOW_METRICS_TABLE} "
        f"WHERE model_version = '{model_version}' "
        "ORDER BY window_start, window_end",
    )
    if not output:
        return []
    rows: list[tuple[Any, ...]] = []
    for line in output.splitlines():
        values = line.split("\t")
        assert len(values) == 8
        rows.append(
            (
                values[0],
                values[1],
                int(values[2]),
                int(values[3]),
                float(values[4]),
                int(values[5]),
                int(values[6]),
                int(values[7]),
            )
        )
    return rows


def _cleanup_mysql_rows(config: MySQLConfig, model_version: str) -> None:
    assert re.fullmatch(r"s6-it-[0-9a-f]+", model_version)
    for table_name in (
        STREAM_WINDOW_METRICS_TABLE,
        STREAM_WINDOW_METRICS_STAGE_TABLE,
    ):
        try:
            _mysql_query(
                config,
                f"DELETE FROM {table_name} WHERE model_version = '{model_version}'",
            )
        except Exception as exc:  # pragma: no cover - cleanup diagnostics only
            print(f"warning: MySQL integration cleanup failed: {type(exc).__name__}")


def _make_event(
    *,
    application_id: str,
    base_time: datetime,
    offset_seconds: int,
    probability_default: float,
    prediction: int,
    risk_band: str,
    model_version: str,
) -> dict[str, object]:
    event_time = base_time + timedelta(seconds=offset_seconds)
    payload: dict[str, object] = {
        "schema_version": PREDICTION_MESSAGE_SCHEMA_VERSION,
        "application_id": application_id,
        "event_time": format_kafka_timestamp(event_time),
        "ingest_time": format_kafka_timestamp(event_time + timedelta(seconds=1)),
        "prediction_time": format_kafka_timestamp(
            event_time + timedelta(seconds=2)
        ),
        "probability_default": probability_default,
        "prediction": prediction,
        "risk_band": risk_band,
        "model_version": model_version,
    }
    assert tuple(payload) == PREDICTION_MESSAGE_COLUMNS
    return payload


def _encode_event(event: dict[str, object]) -> bytes:
    return json.dumps(
        event,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _produce_events(
    producer: KafkaProducer,
    topic: str,
    events: list[dict[str, object]],
) -> None:
    for event in events:
        application_id = str(event["application_id"])
        assert event["prediction"] in {0, 1}
        assert 0.0 <= float(event["probability_default"]) <= 1.0
        producer.send(
            topic,
            key=application_id.encode("utf-8"),
            value=_encode_event(event),
        ).get(timeout=30)
    producer.flush()


def _run_window_app(
    *,
    checkpoint_path: str | Path,
    topic: str,
    topics: _Topics,
    config: MySQLConfig,
    window_duration: str,
    watermark_delay: str,
) -> _RunResult:
    env = os.environ.copy()
    env.update(
        {
            "SPARK_MASTER": "local[2]",
            "KAFKA_RAW_TOPIC": topics.unused_raw,
            "KAFKA_PREDICTION_TOPIC": topic,
            "KAFKA_SMOKE_TOPIC": topics.unused_smoke,
        }
    )
    completed = subprocess.run(
        [
            "bash",
            str(PROJECT_ROOT / "scripts/run_window.sh"),
            str(PROJECT_ROOT / "configs/local.yaml"),
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "earliest",
            "--window-duration",
            window_duration,
            "--watermark-delay",
            watermark_delay,
            "--once",
        ],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=300,
    )
    result = _RunResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )
    if result.returncode != 0:
        combined = _safe_output(
            result.stdout + "\n" + result.stderr,
            config.password,
        )
        raise AssertionError(
            f"run_window.sh failed with exit code {result.returncode}: {combined}"
        )
    if config.password:
        assert config.password not in result.stdout
        assert config.password not in result.stderr
    combined = result.stdout + "\n" + result.stderr
    assert COMPLETED_STATUS_PATTERN.search(combined)
    return result


def _batch_summary_counts(result: _RunResult) -> tuple[int, int]:
    combined = result.stdout + "\n" + result.stderr
    window_count = 0
    inserted_count = 0
    for match in BATCH_SUMMARY_PATTERN.finditer(combined):
        window_count += int(match.group("window_count"))
        inserted_count += int(match.group("mysql_inserted_count"))
    return window_count, inserted_count


def _progress_events(result: _RunResult) -> list[dict[str, Any]]:
    combined = result.stdout + "\n" + result.stderr
    events: list[dict[str, Any]] = []
    for match in PROGRESS_PATTERN.finditer(combined):
        operators: list[dict[str, Any]] = []
        for operator_match in STATE_OPERATOR_PATTERN.finditer(
            match.group("operators")
        ):
            operators.append(
                {
                    "name": operator_match.group("name"),
                    "numRowsTotal": int(operator_match.group("total")),
                    "numRowsDroppedByWatermark": int(
                        operator_match.group("dropped")
                    ),
                }
            )
        events.append(
            {
                "batch_id": int(match.group("batch_id")),
                "numInputRows": int(match.group("input_rows")),
                "stateOperators": operators,
            }
        )
    return events


def _assert_input_rows(result: _RunResult, expected: int) -> None:
    events = _progress_events(result)
    assert events, "run_window.sh output did not contain window_progress"
    observed = sum(int(event["numInputRows"]) for event in events)
    assert observed == expected, (
        f"expected {expected} input rows in window_progress, observed {observed}"
    )


def _tree_fingerprint(
    root: str | Path,
) -> tuple[tuple[str, int, str], ...]:
    if isinstance(root, str):
        parsed = urlparse(root)
        if parsed.scheme == "file" and parsed.netloc in {"", "localhost"}:
            local_root = Path(unquote(parsed.path))
        else:
            local_root = Path(root)
    else:
        local_root = root
    assert local_root.is_dir()
    entries: list[tuple[str, int, str]] = []
    for path in sorted(item for item in local_root.rglob("*") if item.is_file()):
        relative = str(path.relative_to(local_root))
        entries.append(
            (
                relative,
                path.stat().st_size,
                hashlib.sha256(path.read_bytes()).hexdigest(),
            )
        )
    return tuple(entries)


def _expected_main_rows(
    main_base: datetime,
    *,
    model_version: str,
) -> list[tuple[Any, ...]]:
    return [
        (
            format_kafka_timestamp(main_base),
            format_kafka_timestamp(main_base + timedelta(seconds=10)),
            4,
            1,
            0.45,
            2,
            1,
            1,
        ),
        (
            format_kafka_timestamp(main_base + timedelta(seconds=10)),
            format_kafka_timestamp(main_base + timedelta(seconds=20)),
            3,
            1,
            1.25 / 3,
            1,
            1,
            1,
        ),
    ]


def _expected_alternate_rows(
    alternate_base: datetime,
) -> list[tuple[Any, ...]]:
    return [
        (
            format_kafka_timestamp(alternate_base),
            format_kafka_timestamp(alternate_base + timedelta(seconds=5)),
            2,
            1,
            0.5,
            1,
            0,
            1,
        ),
        (
            format_kafka_timestamp(alternate_base + timedelta(seconds=5)),
            format_kafka_timestamp(alternate_base + timedelta(seconds=10)),
            2,
            1,
            0.625,
            0,
            1,
            1,
        ),
    ]


def _assert_window_rows(
    observed: list[tuple[Any, ...]],
    expected: list[tuple[Any, ...]],
    *,
    model_version: str,
) -> None:
    assert len(observed) == len(expected), (
        f"model_version={model_version} observed={observed} expected={expected}"
    )
    for observed_row, expected_row in zip(observed, expected, strict=True):
        assert observed_row[:4] == expected_row[:4]
        assert observed_row[4] == pytest.approx(expected_row[4], abs=1e-9)
        assert observed_row[5:] == expected_row[5:]


def test_real_s6_window_chain_watermark_recovery_replay_and_parameter_change(
    tmp_path: Path,
) -> None:
    config = load_config(config_path=PROJECT_ROOT / "configs/local.yaml")
    _init_mysql()

    suffix = uuid.uuid4().hex[:12]
    model_version = f"s6-it-{suffix}"
    minute_offset = int(suffix, 16) % (24 * 60)
    main_base = datetime(2026, 12, 16, 0, 0, tzinfo=SHANGHAI_TZ) + timedelta(
        minutes=minute_offset
    )
    alternate_base = main_base + timedelta(days=2)
    topics = _make_topics(suffix)
    topic_names = [
        topics.main_prediction,
        topics.replay_prediction,
        topics.alternate_prediction,
    ]
    checkpoint_main = (tmp_path / "checkpoint-main").as_uri()
    checkpoint_replay = (tmp_path / "checkpoint-replay").as_uri()
    checkpoint_alternate = (tmp_path / "checkpoint-alternate").as_uri()

    app_prefix = f"s6-it-{suffix}"
    window_zero_events = [
        _make_event(
            application_id=f"{app_prefix}-a",
            base_time=main_base,
            offset_seconds=1,
            probability_default=0.10,
            prediction=0,
            risk_band="LOW",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-b",
            base_time=main_base,
            offset_seconds=3,
            probability_default=0.50,
            prediction=0,
            risk_band="MEDIUM",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-c",
            base_time=main_base,
            offset_seconds=5,
            probability_default=0.90,
            prediction=1,
            risk_band="HIGH",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-d",
            base_time=main_base,
            offset_seconds=7,
            probability_default=0.30,
            prediction=0,
            risk_band="LOW",
            model_version=model_version,
        ),
    ]
    duplicate_event = window_zero_events[1]
    window_one_events = [
        _make_event(
            application_id=f"{app_prefix}-e",
            base_time=main_base,
            offset_seconds=11,
            probability_default=0.15,
            prediction=0,
            risk_band="LOW",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-f",
            base_time=main_base,
            offset_seconds=13,
            probability_default=0.70,
            prediction=1,
            risk_band="HIGH",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-g",
            base_time=main_base,
            offset_seconds=15,
            probability_default=0.40,
            prediction=0,
            risk_band="MEDIUM",
            model_version=model_version,
        ),
    ]
    initial_events = [
        *window_zero_events[:2],
        duplicate_event,
        *window_zero_events[2:],
        *window_one_events,
    ]
    advance_event = _make_event(
        application_id=f"{app_prefix}-advance",
        base_time=main_base,
        offset_seconds=45,
        probability_default=0.05,
        prediction=0,
        risk_band="LOW",
        model_version=model_version,
    )
    late_event = _make_event(
        application_id=f"{app_prefix}-late",
        base_time=main_base,
        offset_seconds=4,
        probability_default=0.99,
        prediction=1,
        risk_band="HIGH",
        model_version=model_version,
    )
    replay_events = [*initial_events, duplicate_event, advance_event]
    alternate_events = [
        _make_event(
            application_id=f"{app_prefix}-a2",
            base_time=alternate_base,
            offset_seconds=1,
            probability_default=0.10,
            prediction=0,
            risk_band="LOW",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-b2",
            base_time=alternate_base,
            offset_seconds=2,
            probability_default=0.90,
            prediction=1,
            risk_band="HIGH",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-c2",
            base_time=alternate_base,
            offset_seconds=6,
            probability_default=0.40,
            prediction=0,
            risk_band="MEDIUM",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-d2",
            base_time=alternate_base,
            offset_seconds=7,
            probability_default=0.85,
            prediction=1,
            risk_band="HIGH",
            model_version=model_version,
        ),
        _make_event(
            application_id=f"{app_prefix}-advance2",
            base_time=alternate_base,
            offset_seconds=25,
            probability_default=0.05,
            prediction=0,
            risk_band="LOW",
            model_version=model_version,
        ),
    ]

    admin = KafkaAdminClient(
        bootstrap_servers=config.kafka.bootstrap_servers,
        client_id=f"s6-it-admin-{suffix}",
        request_timeout_ms=15000,
    )
    producer = KafkaProducer(
        bootstrap_servers=config.kafka.bootstrap_servers,
        acks="all",
        linger_ms=0,
        retries=3,
        request_timeout_ms=30000,
        client_id=f"s6-it-producer-{suffix}",
    )
    consumer = _make_consumer(config.kafka.bootstrap_servers)
    topics_created = False
    table_ready = False
    try:
        _create_topics(admin, topic_names)
        topics_created = True
        table_ready = True
        _wait_for_topic_rows(consumer, topics.main_prediction, expected_rows=0)
        _wait_for_topic_rows(consumer, topics.replay_prediction, expected_rows=0)
        _wait_for_topic_rows(consumer, topics.alternate_prediction, expected_rows=0)

        # Run A: process an incomplete set of windows and stop.
        _produce_events(producer, topics.main_prediction, initial_events)
        _wait_for_topic_rows(
            consumer,
            topics.main_prediction,
            expected_rows=len(initial_events),
        )
        result_a = _run_window_app(
            checkpoint_path=checkpoint_main,
            topic=topics.main_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        _assert_input_rows(result_a, len(initial_events))
        assert _batch_summary_counts(result_a) == (0, 0)
        assert _mysql_window_count(config.mysql, model_version) == 0

        # Run B1: same checkpoint receives a duplicate within the watermark
        # state range; old offsets are not replayed and no window is yet done.
        _produce_events(producer, topics.main_prediction, [duplicate_event])
        _wait_for_topic_rows(
            consumer,
            topics.main_prediction,
            expected_rows=len(initial_events) + 1,
        )
        result_b1 = _run_window_app(
            checkpoint_path=checkpoint_main,
            topic=topics.main_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        _assert_input_rows(result_b1, 1)
        assert _batch_summary_counts(result_b1) == (0, 0)
        assert _mysql_window_count(config.mysql, model_version) == 0

        # Run B2: append a later event, restore state, advance the watermark,
        # and emit only the two completed windows.
        _produce_events(producer, topics.main_prediction, [advance_event])
        _wait_for_topic_rows(
            consumer,
            topics.main_prediction,
            expected_rows=len(initial_events) + 2,
        )
        result_b2 = _run_window_app(
            checkpoint_path=checkpoint_main,
            topic=topics.main_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        _assert_input_rows(result_b2, 1)
        assert _batch_summary_counts(result_b2) == (2, 2)
        assert _mysql_window_count(config.mysql, model_version) == 2
        expected_main = _expected_main_rows(
            main_base,
            model_version=model_version,
        )
        _assert_window_rows(
            _mysql_window_rows(config.mysql, model_version),
            expected_main,
            model_version=model_version,
        )

        # Run C: a late event beyond the current watermark is dropped and
        # reported by the state operator progress counters.
        _produce_events(producer, topics.main_prediction, [late_event])
        _wait_for_topic_rows(
            consumer,
            topics.main_prediction,
            expected_rows=len(initial_events) + 3,
        )
        result_c = _run_window_app(
            checkpoint_path=checkpoint_main,
            topic=topics.main_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        _assert_input_rows(result_c, 1)
        assert _batch_summary_counts(result_c) == (0, 0)
        progress_c = _progress_events(result_c)
        dropped_counts = [
            int(operator["numRowsDroppedByWatermark"])
            for event in progress_c
            for operator in event["stateOperators"]
        ]
        assert any(count > 0 for count in dropped_counts), (
            f"expected numRowsDroppedByWatermark > 0; progress={progress_c}"
        )
        assert _mysql_window_count(config.mysql, model_version) == 2
        _assert_window_rows(
            _mysql_window_rows(config.mysql, model_version),
            expected_main,
            model_version=model_version,
        )

        checkpoint_main_before_replay = _tree_fingerprint(checkpoint_main)

        # Replay the same non-late events with a new checkpoint. The two
        # completed windows are observed again but MySQL inserts no duplicate.
        _produce_events(producer, topics.replay_prediction, replay_events)
        _wait_for_topic_rows(
            consumer,
            topics.replay_prediction,
            expected_rows=len(replay_events),
        )
        result_replay = _run_window_app(
            checkpoint_path=checkpoint_replay,
            topic=topics.replay_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        _assert_input_rows(result_replay, len(replay_events))
        assert _batch_summary_counts(result_replay) == (2, 0)
        assert _mysql_window_count(config.mysql, model_version) == 2
        _assert_window_rows(
            _mysql_window_rows(config.mysql, model_version),
            expected_main,
            model_version=model_version,
        )

        # Change both window duration and watermark delay with a new
        # checkpoint and an isolated event-time range. The short windows split
        # four nearby events that one default 10-second window would combine.
        _produce_events(producer, topics.alternate_prediction, alternate_events)
        _wait_for_topic_rows(
            consumer,
            topics.alternate_prediction,
            expected_rows=len(alternate_events),
        )
        result_alternate = _run_window_app(
            checkpoint_path=checkpoint_alternate,
            topic=topics.alternate_prediction,
            topics=topics,
            config=config.mysql,
            window_duration=ALT_WINDOW_DURATION,
            watermark_delay=ALT_WATERMARK_DELAY,
        )
        _assert_input_rows(result_alternate, len(alternate_events))
        assert _batch_summary_counts(result_alternate) == (2, 2)
        expected_alternate = _expected_alternate_rows(alternate_base)
        assert _mysql_window_count(config.mysql, model_version) == 4
        _assert_window_rows(
            _mysql_window_rows(config.mysql, model_version),
            sorted(
                [*expected_main, *expected_alternate],
                key=lambda row: (row[0], row[1]),
            ),
            model_version=model_version,
        )
        assert _tree_fingerprint(checkpoint_main) == checkpoint_main_before_replay
    finally:
        consumer.close()
        producer.close(timeout=10)
        if topics_created:
            _delete_topics(admin, topic_names)
        else:
            admin.close()
        if table_ready:
            _cleanup_mysql_rows(config.mysql, model_version)
