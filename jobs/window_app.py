#!/usr/bin/env python3
"""S6 Structured Streaming event-time window aggregation application."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession
from pyspark.sql.streaming.listener import (
    QueryProgressEvent,
    StreamingQueryListener,
)

from credit_default.config import AppConfig, WindowConfig, load_config
from credit_default.mysql_io import write_stream_window_metrics
from credit_default.window_aggregation import (
    WindowBatchSummary,
    build_window_aggregation,
    decode_prediction_messages,
    process_window_batch,
)

DEFAULT_CONFIG_PATH = "configs/local.yaml"
APP_NAME = "s6-watermark-windows"
SESSION_TIMEZONE = "Asia/Shanghai"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "S6 window aggregation: consume s4-v1 prediction events from Kafka, "
            "apply event-time Watermark and deduplication, aggregate completed "
            "windows, and write MySQL window metrics idempotently."
        )
    )
    parser.add_argument("--config", default=DEFAULT_CONFIG_PATH)
    parser.add_argument(
        "--checkpoint-path",
        help=(
            "Override window.checkpoint_path. Existing checkpoints are reused "
            "and never reset automatically."
        ),
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        help="Override the Kafka startingOffsets used when no checkpoint exists.",
    )
    parser.add_argument(
        "--window-duration",
        help="Override window.window_duration, for example '10 seconds'.",
    )
    parser.add_argument(
        "--watermark-delay",
        help="Override window.watermark_delay, for example '20 seconds'.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run one availableNow micro-batch and exit; otherwise use processingTime.",
    )
    return parser


def _validate_checkpoint_not_file(
    checkpoint_path: str,
    *,
    project_root: Path,
) -> None:
    parsed = urlparse(checkpoint_path)
    if parsed.scheme not in {"", "file"}:
        return
    if parsed.scheme == "file" and parsed.netloc not in {"", "localhost"}:
        return

    local_path = (
        Path(unquote(parsed.path)) if parsed.scheme == "file" else Path(checkpoint_path)
    )
    if not local_path.is_absolute():
        local_path = project_root / local_path
    if local_path.exists() and not local_path.is_dir():
        raise ValueError(
            f"checkpoint path must not be an existing file: {checkpoint_path}"
        )


def resolve_startup_settings(
    args: argparse.Namespace,
) -> tuple[AppConfig, str, str]:
    """Load config and resolve validated window/checkpoint settings without Spark."""
    config = load_config(config_path=args.config)

    window_updates: dict[str, Any] = {}
    for arg_name, field_name in (
        ("checkpoint_path", "checkpoint_path"),
        ("starting_offsets", "starting_offsets"),
        ("window_duration", "window_duration"),
        ("watermark_delay", "watermark_delay"),
    ):
        value = getattr(args, arg_name, None)
        if value is not None:
            window_updates[field_name] = value

    if window_updates:
        try:
            window: WindowConfig = replace(config.window, **window_updates)
        except ValueError as exc:
            raise ValueError(f"invalid window settings: {exc}") from exc
        config = replace(config, window=window)

    checkpoint_path = config.window.checkpoint_path
    _validate_checkpoint_not_file(
        checkpoint_path,
        project_root=config.project_root,
    )
    return config, checkpoint_path, config.window.starting_offsets


def _safe_exception_text(
    exc: BaseException,
    *,
    config: AppConfig | None = None,
) -> str:
    message = str(exc)
    secrets: list[str] = []
    if config is not None:
        secrets.append(config.mysql.password)
    env_password = os.environ.get("MYSQL_PASSWORD")
    if env_password:
        secrets.append(env_password)
    for secret in secrets:
        if secret:
            message = message.replace(secret, "***")
    return f"{type(exc).__name__}: {message}" if message else type(exc).__name__


def _print_batch_summary(summary: WindowBatchSummary) -> None:
    print(
        "batch_id={batch_id} window_count={window_count} "
        "mysql_inserted_count={mysql_inserted_count}".format(
            batch_id=summary.batch_id,
            window_count=summary.window_count,
            mysql_inserted_count=summary.mysql_inserted_count,
        ),
        flush=True,
    )


def _stop_query_quietly(query: object | None) -> None:
    if query is None:
        return
    try:
        query.stop()  # type: ignore[attr-defined]
    except Exception:
        pass


def _stop_spark_quietly(spark: object | None) -> None:
    if spark is None:
        return
    try:
        spark.stop()  # type: ignore[attr-defined]
    except Exception:
        pass


def _remove_listener_quietly(spark: object | None, listener: object | None) -> None:
    if spark is None or listener is None:
        return
    try:
        spark.streams.removeListener(listener)  # type: ignore[attr-defined]
    except Exception:
        pass


def _progress_field(
    source: object,
    names: tuple[str, ...],
    default: Any = None,
) -> Any:
    if isinstance(source, Mapping):
        for name in names:
            if name in source and source[name] is not None:
                return source[name]
        return default
    for name in names:
        value = getattr(source, name, None)
        if value is not None:
            return value
    return default


class _WindowProgressListener(StreamingQueryListener):
    """Emit concise progress facts, including Watermark-dropped state rows."""

    def onQueryStarted(self, event: object) -> None:
        return None

    def onQueryProgress(self, event: QueryProgressEvent) -> None:
        progress = getattr(event, "progress", None)
        try:
            if progress is None:
                print(
                    "window_progress batch_id=unknown numInputRows=0 stateOperators=[]",
                    flush=True,
                )
                return

            batch_id = _progress_field(
                progress,
                ("batchId", "batch_id"),
                "unknown",
            )
            num_input_rows = _progress_field(
                progress,
                ("numInputRows", "num_input_rows"),
                0,
            )
            operators = (
                _progress_field(
                    progress,
                    ("stateOperators", "state_operators"),
                    [],
                )
                or []
            )
            operator_parts: list[str] = []
            for index, operator in enumerate(operators):
                operator_name = (
                    _progress_field(
                        operator,
                        ("operatorName", "operator_name"),
                        f"state-{index}",
                    )
                    or f"state-{index}"
                )
                total = _progress_field(
                    operator,
                    ("numRowsTotal", "num_rows_total"),
                    0,
                )
                dropped = _progress_field(
                    operator,
                    ("numRowsDroppedByWatermark", "num_rows_dropped_by_watermark"),
                    0,
                )
                operator_parts.append(
                    f"{operator_name}:numRowsTotal={total}:"
                    f"numRowsDroppedByWatermark={dropped}"
                )
            print(
                "window_progress "
                f"batch_id={batch_id} numInputRows={num_input_rows} "
                f"stateOperators=[{';'.join(operator_parts)}]",
                flush=True,
            )
        except Exception as exc:
            print(
                f"window_progress_error={type(exc).__name__}",
                flush=True,
            )

    def onQueryTerminated(self, event: object) -> None:
        return None


def _build_batch_callback(*, config: AppConfig):
    def _callback(batch_df: Any, batch_id: int) -> None:
        summary = process_window_batch(
            batch_df,
            batch_id,
            mysql_config=config.mysql,
            write_mysql=write_stream_window_metrics,
        )
        _print_batch_summary(summary)

    return _callback


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    config: AppConfig | None = None
    spark: SparkSession | None = None
    query: object | None = None
    listener: _WindowProgressListener | None = None
    application_id = "unknown"

    try:
        config, checkpoint_path, starting_offsets = resolve_startup_settings(args)
    except Exception as exc:
        print(
            f"error: {_safe_exception_text(exc)}",
            file=sys.stderr,
            flush=True,
        )
        return 2

    try:
        spark = (
            SparkSession.builder.appName(APP_NAME)
            .master(config.spark_master)
            .getOrCreate()
        )
        spark.conf.set("spark.sql.session.timeZone", SESSION_TIMEZONE)
        application_id = str(spark.sparkContext.applicationId)

        listener = _WindowProgressListener()
        spark.streams.addListener(listener)

        stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka.bootstrap_servers)
            .option("subscribe", config.kafka.prediction_topic)
            .option("startingOffsets", starting_offsets)
            .load()
        )
        decoded = decode_prediction_messages(stream)
        aggregated = build_window_aggregation(
            decoded,
            window_duration=config.window.window_duration,
            watermark_delay=config.window.watermark_delay,
        )
        writer = (
            aggregated.writeStream.outputMode("append")
            .foreachBatch(_build_batch_callback(config=config))
            .option("checkpointLocation", checkpoint_path)
        )
        if args.once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(
                processingTime=f"{config.window.trigger_interval_seconds} seconds"
            )
        query = writer.start()
        query.awaitTermination()
        query_exception = query.exception()
        if query_exception is not None:
            raise RuntimeError(
                _safe_exception_text(query_exception, config=config)
            )
    except KeyboardInterrupt:
        _stop_query_quietly(query)
        print(
            f"application_id={application_id} stream_status=interrupted "
            "exit_code=130",
            file=sys.stderr,
            flush=True,
        )
        return 130
    except Exception as exc:
        _stop_query_quietly(query)
        print(
            f"error: {_safe_exception_text(exc, config=config)}",
            file=sys.stderr,
            flush=True,
        )
        print(
            f"application_id={application_id} stream_status=failed exit_code=1",
            file=sys.stderr,
            flush=True,
        )
        return 1
    else:
        print(
            f"application_id={application_id} stream_status=completed exit_code=0",
            flush=True,
        )
        return 0
    finally:
        _remove_listener_quietly(spark, listener)
        _stop_spark_quietly(spark)


if __name__ == "__main__":
    raise SystemExit(main())
