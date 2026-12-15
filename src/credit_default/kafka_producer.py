"""Controlled single-in-flight Kafka replay producer and summary metrics."""

from __future__ import annotations

import json
import math
import sys
import time
from collections.abc import Callable, Iterator, Sequence
from datetime import datetime
from pathlib import Path
from typing import Protocol, runtime_checkable

from credit_default.config import ReplayConfig
from credit_default.replay import (
    EventTimeGenerator,
    ReplayRow,
    build_raw_event,
    encode_raw_record,
    format_kafka_timestamp,
)

PROGRESS_EVERY = 100
_LATENCY_KEYS = ("min", "mean", "p50", "p95", "p99", "max")


@runtime_checkable
class KafkaFutureLike(Protocol):
    def get(self, timeout: float | None = None) -> object:
        ...


@runtime_checkable
class KafkaProducerLike(Protocol):
    def send(self, topic: str, key: bytes, value: bytes) -> KafkaFutureLike:
        ...


class RateLimiter:
    def __init__(
        self,
        rate_per_second: float,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if (
            isinstance(rate_per_second, bool)
            or not isinstance(rate_per_second, (int, float))
            or not math.isfinite(float(rate_per_second))
            or float(rate_per_second) < 0
        ):
            raise ValueError("rate_per_second must be a finite non-negative number")
        self._rate_per_second = float(rate_per_second)
        self._interval = (
            0.0 if self._rate_per_second == 0.0 else 1.0 / self._rate_per_second
        )
        self._clock = clock
        self._sleep = sleep
        self._next_slot: float | None = None

    def wait(self) -> None:
        if self._rate_per_second == 0.0:
            return
        now = self._clock()
        if self._next_slot is None:
            self._next_slot = now + self._interval
            return
        if now < self._next_slot:
            delay = self._next_slot - now
            self._sleep(delay)
            self._next_slot += self._interval
            return
        self._next_slot = now + self._interval


def iter_replay_rows(
    rows: Sequence[ReplayRow],
    *,
    limit: int | None,
    loop: bool,
) -> Iterator[tuple[int, ReplayRow]]:
    row_list = list(rows)
    if not row_list:
        raise ValueError("rows must not be empty")
    if limit is not None:
        if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
            raise ValueError("limit must be a positive integer")
    if not loop and limit is not None and limit > len(row_list):
        raise ValueError("limit cannot exceed the number of input rows without loop")

    total = limit if loop or limit is not None else len(row_list)
    sequence = 0
    while total is None or sequence < total:
        yield sequence, row_list[sequence % len(row_list)]
        sequence += 1


def _nearest_rank(sorted_values: Sequence[float], quantile: float) -> float:
    index = max(0, math.ceil(quantile * len(sorted_values)) - 1)
    return float(sorted_values[index])


def _latency_summary(latencies_ms: Sequence[float]) -> dict[str, float | None]:
    if not latencies_ms:
        return {key: None for key in _LATENCY_KEYS}
    ordered = sorted(float(value) for value in latencies_ms)
    return {
        "min": ordered[0],
        "mean": sum(ordered) / len(ordered),
        "p50": _nearest_rank(ordered, 0.50),
        "p95": _nearest_rank(ordered, 0.95),
        "p99": _nearest_rank(ordered, 0.99),
        "max": ordered[-1],
    }


def _current_aware_datetime() -> datetime:
    return datetime.now().astimezone()


def _write_summary(path: str | Path, summary: dict[str, object]) -> None:
    destination = Path(path)
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )


def run_replay_producer(
    *,
    producer: KafkaProducerLike,
    rows: Sequence[ReplayRow],
    config: ReplayConfig,
    topic: str,
    bootstrap_servers: str,
    input_path: str,
    summary_path: str | Path,
    limit: int | None = None,
    loop: bool = False,
    ack_timeout_seconds: float = 30.0,
    clock: Callable[[], datetime] | None = None,
    monotonic: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
) -> dict[str, object]:
    clock_fn = _current_aware_datetime if clock is None else clock
    event_generator = EventTimeGenerator(config)
    rate_limiter = RateLimiter(config.rate_per_second, clock=monotonic, sleep=sleep)

    attempted = 0
    succeeded = 0
    failed = 0
    interrupted = False
    value_bytes_acknowledged = 0
    latencies_ms: list[float] = []
    first_application_id: str | None = None
    last_application_id: str | None = None

    monotonic_started = monotonic()
    started_at = format_kafka_timestamp(clock_fn())

    def build_summary() -> dict[str, object]:
        finished_at = format_kafka_timestamp(clock_fn())
        duration_seconds = max(0.0, monotonic() - monotonic_started)
        throughput = (
            succeeded / duration_seconds if duration_seconds > 0.0 else 0.0
        )
        return {
            "topic": topic,
            "bootstrap_servers": bootstrap_servers,
            "input_path": str(input_path),
            "started_at": started_at,
            "finished_at": finished_at,
            "duration_seconds": duration_seconds,
            "attempted": attempted,
            "succeeded": succeeded,
            "failed": failed,
            "interrupted": interrupted,
            "value_bytes_acknowledged": value_bytes_acknowledged,
            "throughput_messages_per_second": throughput,
            "send_to_ack_latency_ms": _latency_summary(latencies_ms),
            "rate_per_second": config.rate_per_second,
            "limit": limit,
            "loop": loop,
            "random_seed": config.random_seed,
            "first_application_id": first_application_id,
            "last_application_id": last_application_id,
        }

    try:
        for sequence, row in iter_replay_rows(rows, limit=limit, loop=loop):
            rate_limiter.wait()
            event_time = event_generator.next(sequence)
            ingest_time = clock_fn()
            event = build_raw_event(row, event_time=event_time, ingest_time=ingest_time)
            key, value = encode_raw_record(event)
            application_id = str(event["application_id"])

            attempted += 1
            if first_application_id is None:
                first_application_id = application_id
            last_application_id = application_id

            send_started = monotonic()
            try:
                future = producer.send(topic, key=key, value=value)
                future.get(timeout=ack_timeout_seconds)
                send_finished = monotonic()
            except Exception as exc:
                failed += 1
                _write_summary(summary_path, build_summary())
                raise RuntimeError(
                    f"Kafka send/ack failed for application_id={application_id}"
                ) from exc

            succeeded += 1
            value_bytes_acknowledged += len(value)
            latencies_ms.append((send_finished - send_started) * 1000.0)

            if succeeded % PROGRESS_EVERY == 0:
                elapsed = max(0.0, monotonic() - monotonic_started)
                current_throughput = succeeded / elapsed if elapsed > 0.0 else 0.0
                print(
                    "progress: "
                    f"succeeded={succeeded} "
                    f"throughput_messages_per_second={current_throughput:.2f}",
                    file=sys.stderr,
                )
    except KeyboardInterrupt:
        interrupted = True
        _write_summary(summary_path, build_summary())
        raise

    summary = build_summary()
    _write_summary(summary_path, summary)
    return summary
