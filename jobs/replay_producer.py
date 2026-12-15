#!/usr/bin/env python3
"""Controlled S4 replay producer CLI for the raw Kafka application topic."""

from __future__ import annotations

import argparse
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from urllib.parse import unquote, urlparse

from kafka import KafkaProducer

from credit_default.config import AppConfig, KafkaConfig, ReplayConfig, load_config
from credit_default.kafka_producer import KafkaProducerLike, run_replay_producer
from credit_default.replay import load_test_rows

DEFAULT_CONFIG_PATH = "configs/local.yaml"
DEFAULT_SUMMARY_RELATIVE_PATH = Path("data") / "replay" / "producer_summary.json"
ACK_TIMEOUT_SECONDS = 30.0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Replay local test CSV rows as controlled s4-v1 Kafka raw events."
        )
    )
    parser.add_argument("--config", default=DEFAULT_CONFIG_PATH)
    parser.add_argument("--input-path")
    parser.add_argument("--bootstrap-servers")
    parser.add_argument("--topic")
    parser.add_argument("--rate")
    parser.add_argument("--limit")
    parser.add_argument("--loop", action="store_true")
    parser.add_argument("--seed")
    parser.add_argument("--summary-path")
    return parser


def _local_input_path(value: str, *, project_root: Path) -> Path:
    text = value.strip()
    if not text:
        raise ValueError("input path must not be empty")
    parsed = urlparse(text)
    if parsed.scheme:
        if parsed.scheme != "file" or parsed.netloc not in {"", "localhost"}:
            raise ValueError(
                "input path must be local; pass --input-path with a local cs-test.csv"
            )
        uri_path = Path(unquote(parsed.path))
        if not uri_path.is_absolute():
            raise ValueError("file:// input URI must contain an absolute path")
        return uri_path
    path = Path(text).expanduser()
    if not path.is_absolute():
        path = project_root / path
    return path.resolve()


def _parse_positive_limit(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        limit = int(value, 10)
    except ValueError as exc:
        raise ValueError("--limit must be a positive integer") from exc
    if limit <= 0:
        raise ValueError("--limit must be a positive integer")
    return limit


def _apply_overrides(
    config: AppConfig,
    args: argparse.Namespace,
) -> tuple[KafkaConfig, ReplayConfig]:
    kafka = config.kafka
    if args.bootstrap_servers is not None:
        try:
            kafka = replace(kafka, bootstrap_servers=args.bootstrap_servers)
        except ValueError as exc:
            raise ValueError("invalid --bootstrap-servers value") from exc

    if args.topic is not None:
        if args.topic == kafka.prediction_topic:
            raise ValueError(
                "--topic must not target the prediction topic during S4 replay"
            )
        try:
            kafka = replace(kafka, raw_topic=args.topic)
        except ValueError as exc:
            raise ValueError("invalid --topic value") from exc

    replay = config.replay
    if args.rate is not None:
        try:
            rate = float(args.rate)
        except ValueError as exc:
            raise ValueError(
                "--rate must be a finite non-negative number"
            ) from exc
        try:
            replay = replace(replay, rate_per_second=rate)
        except ValueError as exc:
            raise ValueError(
                "--rate must be a finite non-negative number"
            ) from exc

    if args.seed is not None:
        try:
            seed = int(args.seed, 10)
        except ValueError as exc:
            raise ValueError("--seed must be an integer") from exc
        try:
            replay = replace(replay, random_seed=seed)
        except ValueError as exc:
            raise ValueError("--seed must be an integer") from exc

    return kafka, replay


def _prepare_run(
    args: argparse.Namespace,
) -> tuple[AppConfig, KafkaConfig, ReplayConfig, Path, int | None, Path]:
    config = load_config(config_path=args.config)
    kafka, replay = _apply_overrides(config, args)
    input_value = (
        args.input_path if args.input_path is not None else config.raw_test_path
    )
    input_path = _local_input_path(input_value, project_root=config.project_root)
    if not input_path.is_file():
        raise ValueError(f"input CSV does not exist or is not a file: {input_path}")
    limit = _parse_positive_limit(args.limit)
    if args.loop and args.limit is None:
        limit = None
    rows = load_test_rows(input_path)
    if limit is not None and not args.loop and limit > len(rows):
        raise ValueError("--limit cannot exceed the input row count without --loop")
    if args.summary_path is not None:
        summary_path = Path(args.summary_path).expanduser()
    else:
        summary_path = config.project_root / DEFAULT_SUMMARY_RELATIVE_PATH
    return config, kafka, replay, input_path, limit, summary_path


def _cleanup_producer(producer: KafkaProducerLike) -> bool:
    cleaned = True
    for operation_name, operation in (
        ("flush", producer.flush),
        ("close", producer.close),
    ):
        try:
            operation()
        except Exception as exc:
            cleaned = False
            print(
                f"warning: Kafka producer {operation_name} failed: "
                f"{type(exc).__name__}",
                file=sys.stderr,
            )
    return cleaned


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        config, kafka, replay, input_path, limit, summary_path = _prepare_run(args)
    except Exception as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    producer: KafkaProducer | None = None
    summary: dict[str, object] | None = None
    exit_code = 1
    try:
        producer = KafkaProducer(
            bootstrap_servers=kafka.bootstrap_servers,
            acks="all",
            linger_ms=0,
            retries=3,
            request_timeout_ms=30000,
            client_id="credit-default-replay-producer",
        )
        summary = run_replay_producer(
            producer=producer,
            rows=load_test_rows(input_path),
            config=replay,
            topic=kafka.raw_topic,
            bootstrap_servers=kafka.bootstrap_servers,
            input_path=str(input_path),
            summary_path=summary_path,
            limit=limit,
            loop=args.loop,
            ack_timeout_seconds=ACK_TIMEOUT_SECONDS,
        )
        exit_code = 0
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        exit_code = 130
    except Exception as exc:
        print(f"error: Kafka replay failed: {exc}", file=sys.stderr)
        exit_code = 1
    finally:
        if producer is not None:
            cleanup_ok = _cleanup_producer(producer)
            if exit_code == 0 and not cleanup_ok:
                exit_code = 1

    if exit_code == 0 and summary is not None:
        print(f"summary_path={summary_path}")
        print(f"succeeded={summary['succeeded']}")
        print(f"failed={summary['failed']}")
        print(
            "throughput_messages_per_second="
            f"{float(summary['throughput_messages_per_second']):.2f}"
        )
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
