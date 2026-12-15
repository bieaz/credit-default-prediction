import json
from datetime import datetime, timedelta
from pathlib import Path

import pytest

from credit_default.config import ReplayConfig
from credit_default.kafka_producer import (
    KafkaFutureLike,
    KafkaProducerLike,
    RateLimiter,
    iter_replay_rows,
    run_replay_producer,
)
from credit_default.replay import ReplayRow
from credit_default.schemas import FEATURE_COLUMNS

SUMMARY_KEYS = [
    "topic",
    "bootstrap_servers",
    "input_path",
    "started_at",
    "finished_at",
    "duration_seconds",
    "attempted",
    "succeeded",
    "failed",
    "interrupted",
    "value_bytes_acknowledged",
    "throughput_messages_per_second",
    "send_to_ack_latency_ms",
    "rate_per_second",
    "limit",
    "loop",
    "random_seed",
    "first_application_id",
    "last_application_id",
]

LATENCY_KEYS = ["min", "mean", "p50", "p95", "p99", "max"]


def _row(row_id: int) -> ReplayRow:
    return ReplayRow(
        row_id=row_id,
        features={
            column: (0.5 if column in {"DebtRatio", "MonthlyIncome"} else 1)
            for column in FEATURE_COLUMNS
        },
    )


def _replay_config(**overrides) -> ReplayConfig:
    defaults = {
        "start_time": datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
        "event_interval_ms": 1000,
        "late_event_probability": 0.0,
        "late_event_delay_seconds": 0,
        "random_seed": 7,
        "rate_per_second": 0.0,
    }
    defaults.update(overrides)
    return ReplayConfig(**defaults)


def _sequence_clock(values: list[datetime]):
    iterator = iter(values)

    def clock() -> datetime:
        try:
            return next(iterator)
        except StopIteration as exc:
            raise AssertionError("clock called more times than expected") from exc

    return clock


class _Future:
    def __init__(self, producer: "_FakeProducer", attempt: int) -> None:
        self._producer = producer
        self._attempt = attempt

    def get(self, timeout: float | None = None) -> None:
        self._producer.ack_timeouts.append(timeout)
        if (
            self._producer.interrupt_stage == "ack"
            and self._producer.interrupt_at == self._attempt
        ):
            raise KeyboardInterrupt
        if (
            self._producer.failure_stage == "ack"
            and self._producer.failure_at == self._attempt
        ):
            raise RuntimeError("synthetic ack failure")
        latency = (
            self._producer.latencies[self._attempt - 1]
            if self._attempt <= len(self._producer.latencies)
            else None
        )
        if latency is not None:
            self._producer.monotonic_state[0] += latency / 1000.0


class _FakeProducer:
    def __init__(
        self,
        *,
        failure_stage: str | None = None,
        failure_at: int | None = None,
        interrupt_stage: str | None = None,
        interrupt_at: int | None = None,
        latencies: list[float | None] | None = None,
        monotonic_state: list[float] | None = None,
    ) -> None:
        self.failure_stage = failure_stage
        self.failure_at = failure_at
        self.interrupt_stage = interrupt_stage
        self.interrupt_at = interrupt_at
        self.latencies = latencies or []
        self.monotonic_state = monotonic_state or [0.0]
        self.attempts = 0
        self.sent: list[dict[str, object]] = []
        self.ack_timeouts: list[float | None] = []

    def send(self, topic: str, key: bytes, value: bytes) -> _Future:
        self.attempts += 1
        if self.interrupt_stage == "send" and self.interrupt_at == self.attempts:
            raise KeyboardInterrupt
        if self.failure_stage == "send" and self.failure_at == self.attempts:
            raise RuntimeError("synthetic send failure")
        self.sent.append({"topic": topic, "key": key, "value": value})
        return _Future(self, self.attempts)


class _InterruptingProducer:
    def send(self, topic: str, key: bytes, value: bytes) -> _Future:
        raise KeyboardInterrupt


def _monotonic_from(state: list[float]):
    return lambda: state[0]


def _ticking_clock():
    base = datetime.fromisoformat("2026-12-15T12:00:00+08:00")
    counter = [0]

    def clock() -> datetime:
        value = base + timedelta(seconds=counter[0])
        counter[0] += 1
        return value

    return clock


def test_iter_replay_rows_wraps_loop_with_global_sequence():
    rows = [_row(1), _row(2)]
    assert [(seq, row.row_id) for seq, row in iter_replay_rows(rows, limit=5, loop=True)] == [
        (0, 1),
        (1, 2),
        (2, 1),
        (3, 2),
        (4, 1),
    ]


def test_iter_replay_rows_without_limit_sends_each_row_once():
    rows = [_row(1), _row(2), _row(3)]
    assert [(seq, row.row_id) for seq, row in iter_replay_rows(rows, limit=None, loop=False)] == [
        (0, 1),
        (1, 2),
        (2, 3),
    ]


@pytest.mark.parametrize("invalid_limit", [0, -1, True, False, 1.5, "1", 2])
def test_iter_replay_rows_rejects_invalid_limit(invalid_limit):
    with pytest.raises(ValueError):
        list(iter_replay_rows([_row(1)], limit=invalid_limit, loop=False))


def test_iter_replay_rows_rejects_empty_rows():
    for loop in (False, True):
        with pytest.raises(ValueError):
            list(iter_replay_rows([], limit=None, loop=loop))


def test_rate_limiter_schedules_without_catch_up_bursts():
    now = [0.0]
    sleeps = []
    limiter = RateLimiter(
        10.0,
        clock=lambda: now[0],
        sleep=lambda seconds: (
            sleeps.append(seconds),
            now.__setitem__(0, now[0] + seconds),
        ),
    )
    limiter.wait()
    limiter.wait()
    limiter.wait()
    assert sleeps == pytest.approx([0.1, 0.1])


def test_rate_limiter_skips_missed_slots_without_bursting():
    now = [0.0]
    sleeps = []
    limiter = RateLimiter(
        10.0,
        clock=lambda: now[0],
        sleep=lambda seconds: (
            sleeps.append(seconds),
            now.__setitem__(0, now[0] + seconds),
        ),
    )
    limiter.wait()
    now[0] = 0.35
    limiter.wait()
    limiter.wait()
    limiter.wait()
    assert sleeps == pytest.approx([0.1, 0.1])


def test_rate_limiter_zero_rate_is_noop():
    calls = []
    limiter = RateLimiter(
        0,
        clock=lambda: calls.append("clock") or 0.0,
        sleep=lambda seconds: calls.append(seconds),
    )

    limiter.wait()
    limiter.wait()

    assert calls == []


@pytest.mark.parametrize("bad_rate", [-1.0, float("nan"), float("inf"), True])
def test_rate_limiter_rejects_invalid_rates(bad_rate):
    with pytest.raises(ValueError):
        RateLimiter(bad_rate)


@pytest.mark.parametrize("failure_stage", ["send", "ack"])
def test_send_failure_writes_partial_summary_and_raises(tmp_path, failure_stage):
    with pytest.raises(RuntimeError):
        run_replay_producer(
            producer=_FakeProducer(failure_stage=failure_stage, failure_at=1),
            rows=[_row(1)],
            config=_replay_config(),
            topic="credit_applications",
            bootstrap_servers="127.0.0.1:9092",
            input_path="synthetic.csv",
            summary_path=tmp_path / "summary.json",
            clock=_ticking_clock(),
        )
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 1
    assert summary["interrupted"] is False
    assert summary["value_bytes_acknowledged"] == 0
    assert list(summary["send_to_ack_latency_ms"]) == LATENCY_KEYS
    assert all(value is None for value in summary["send_to_ack_latency_ms"].values())


@pytest.mark.parametrize("interrupt_stage", ["send", "ack"])
def test_interrupt_writes_partial_summary_and_reraises(tmp_path, interrupt_stage):
    with pytest.raises(KeyboardInterrupt):
        run_replay_producer(
            producer=_FakeProducer(interrupt_stage=interrupt_stage, interrupt_at=1),
            rows=[_row(1)],
            config=_replay_config(),
            topic="credit_applications",
            bootstrap_servers="127.0.0.1:9092",
            input_path="synthetic.csv",
            summary_path=tmp_path / "summary.json",
            clock=_ticking_clock(),
        )
    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 0
    assert summary["interrupted"] is True


def test_loop_reuses_application_id_but_advances_event_time(tmp_path):
    producer = _FakeProducer()
    summary = run_replay_producer(
        producer=producer,
        rows=[_row(1)],
        config=_replay_config(rate_per_second=0.0),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=tmp_path / "summary.json",
        limit=3,
        loop=True,
        clock=_ticking_clock(),
    )

    payloads = [json.loads(item["value"].decode("utf-8")) for item in producer.sent]
    assert [payload["application_id"] for payload in payloads] == ["cs-test-1"] * 3
    assert [payload["event_time"] for payload in payloads] == [
        "2026-12-13T10:00:00.000+08:00",
        "2026-12-13T10:00:01.000+08:00",
        "2026-12-13T10:00:02.000+08:00",
    ]
    assert summary["first_application_id"] == "cs-test-1"
    assert summary["last_application_id"] == "cs-test-1"
    assert summary["attempted"] == 3
    assert summary["succeeded"] == 3
    assert summary["failed"] == 0


def test_ingest_time_comes_from_injected_clock_not_event_time(tmp_path):
    producer = _FakeProducer()
    started = datetime.fromisoformat("2026-12-15T12:00:00+08:00")
    ingested = datetime.fromisoformat("2026-12-15T12:00:01.123+08:00")
    finished = datetime.fromisoformat("2026-12-15T12:00:02.456+08:00")

    summary = run_replay_producer(
        producer=producer,
        rows=[_row(1)],
        config=_replay_config(),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=tmp_path / "summary.json",
        clock=_sequence_clock([started, ingested, finished]),
    )

    payload = json.loads(producer.sent[0]["value"].decode("utf-8"))
    assert payload["event_time"] == "2026-12-13T10:00:00.000+08:00"
    assert payload["ingest_time"] == "2026-12-15T12:00:01.123+08:00"
    assert payload["ingest_time"] != payload["event_time"]
    assert summary["started_at"] == "2026-12-15T12:00:00.000+08:00"
    assert summary["finished_at"] == "2026-12-15T12:00:02.456+08:00"
    assert list(payload) == [
        "schema_version",
        "application_id",
        "event_time",
        "ingest_time",
        *FEATURE_COLUMNS,
    ]
    assert producer.sent[0]["key"] == b"cs-test-1"
    assert producer.sent[0]["topic"] == "credit_applications"


def test_failure_message_is_not_counted_in_success_or_latency(tmp_path):
    monotonic_state = [0.0]
    producer = _FakeProducer(
        failure_stage="ack",
        failure_at=2,
        latencies=[10.0, None],
        monotonic_state=monotonic_state,
    )

    with pytest.raises(RuntimeError):
        run_replay_producer(
            producer=producer,
            rows=[_row(1), _row(2)],
            config=_replay_config(),
            topic="credit_applications",
            bootstrap_servers="127.0.0.1:9092",
            input_path="synthetic.csv",
            summary_path=tmp_path / "summary.json",
            clock=_ticking_clock(),
            monotonic=_monotonic_from(monotonic_state),
        )

    summary = json.loads((tmp_path / "summary.json").read_text(encoding="utf-8"))
    assert summary["attempted"] == 2
    assert summary["succeeded"] == 1
    assert summary["failed"] == 1
    assert summary["value_bytes_acknowledged"] == len(producer.sent[0]["value"])
    assert summary["send_to_ack_latency_ms"] == {
        "min": pytest.approx(10.0),
        "mean": pytest.approx(10.0),
        "p50": pytest.approx(10.0),
        "p95": pytest.approx(10.0),
        "p99": pytest.approx(10.0),
        "max": pytest.approx(10.0),
    }


def test_latency_summary_uses_nearest_rank_quantiles(tmp_path):
    monotonic_state = [0.0]
    latencies = [1.0, 5.0, 2.0, 4.0, 3.0]
    producer = _FakeProducer(
        latencies=latencies,
        monotonic_state=monotonic_state,
    )

    summary = run_replay_producer(
        producer=producer,
        rows=[_row(1), _row(2), _row(3), _row(4), _row(5)],
        config=_replay_config(),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=tmp_path / "summary.json",
        clock=_ticking_clock(),
        monotonic=_monotonic_from(monotonic_state),
    )

    latency_summary = summary["send_to_ack_latency_ms"]
    assert latency_summary["min"] == pytest.approx(1.0)
    assert latency_summary["mean"] == pytest.approx(3.0)
    assert latency_summary["p50"] == pytest.approx(3.0)
    assert latency_summary["p95"] == pytest.approx(5.0)
    assert latency_summary["p99"] == pytest.approx(5.0)
    assert latency_summary["max"] == pytest.approx(5.0)
    assert summary["duration_seconds"] == pytest.approx(0.015)
    assert summary["throughput_messages_per_second"] == pytest.approx(5.0 / 0.015)
    assert summary["value_bytes_acknowledged"] == sum(
        len(item["value"]) for item in producer.sent
    )


def test_summary_has_exact_keys_and_is_written_as_json(tmp_path):
    summary_path = tmp_path / "nested" / "summary.json"
    producer = _FakeProducer()

    summary = run_replay_producer(
        producer=producer,
        rows=[_row(1), _row(2)],
        config=_replay_config(rate_per_second=2.5),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=summary_path,
        clock=_ticking_clock(),
        monotonic=lambda: 0.0,
        sleep=lambda _: None,
    )

    assert list(summary) == SUMMARY_KEYS
    assert json.loads(summary_path.read_text(encoding="utf-8")) == summary
    assert summary_path.read_text(encoding="utf-8").startswith("{\n  ")
    assert summary["topic"] == "credit_applications"
    assert summary["bootstrap_servers"] == "127.0.0.1:9092"
    assert summary["input_path"] == "synthetic.csv"
    assert summary["attempted"] == 2
    assert summary["succeeded"] == 2
    assert summary["failed"] == 0
    assert summary["interrupted"] is False
    assert summary["rate_per_second"] == pytest.approx(2.5)
    assert summary["limit"] is None
    assert summary["loop"] is False
    assert summary["random_seed"] == 7


def test_future_get_receives_ack_timeout(tmp_path):
    producer = _FakeProducer()

    run_replay_producer(
        producer=producer,
        rows=[_row(1)],
        config=_replay_config(),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=tmp_path / "summary.json",
        ack_timeout_seconds=7.5,
        clock=_ticking_clock(),
    )

    assert producer.ack_timeouts == [7.5]


def test_summary_does_not_include_raw_feature_values(tmp_path):
    row = ReplayRow(
        row_id=1,
        features={column: 987654321 for column in FEATURE_COLUMNS},
    )
    producer = _FakeProducer()

    summary = run_replay_producer(
        producer=producer,
        rows=[row],
        config=_replay_config(),
        topic="credit_applications",
        bootstrap_servers="127.0.0.1:9092",
        input_path="synthetic.csv",
        summary_path=tmp_path / "summary.json",
        clock=_ticking_clock(),
    )

    serialized = json.dumps(summary)
    assert "987654321" not in serialized
    assert all(column not in summary for column in FEATURE_COLUMNS)
