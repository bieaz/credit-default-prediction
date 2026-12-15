#!/usr/bin/env python3
"""S5 Structured Streaming online inference application."""

from __future__ import annotations

import argparse
import os
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession

from credit_default.config import AppConfig, load_config
from credit_default.mysql_io import write_stream_predictions
from credit_default.prediction import load_prediction_model
from credit_default.streaming_io import (
    BatchSummary,
    process_micro_batch,
    publish_prediction_messages,
)

DEFAULT_CONFIG_PATH = "configs/local.yaml"
APP_NAME = "s5-online-inference"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "S5 online inference: consume s4-v1 Kafka events, predict with the "
            "saved S3 PipelineModel, write MySQL idempotently, and publish predictions."
        )
    )
    parser.add_argument("--config", default=DEFAULT_CONFIG_PATH)
    parser.add_argument(
        "--checkpoint-path",
        help=(
            "Override streaming.checkpoint_path. Existing checkpoints are reused "
            "and never reset automatically."
        ),
    )
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        help="Override the Kafka startingOffsets used when no checkpoint exists.",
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
    """Load config and resolve validated checkpoint/offset settings without Spark."""
    config = load_config(config_path=args.config)

    if args.checkpoint_path is not None:
        try:
            streaming = replace(
                config.streaming,
                checkpoint_path=args.checkpoint_path,
            )
        except ValueError as exc:
            raise ValueError(f"invalid checkpoint path: {exc}") from exc
        checkpoint_path = streaming.checkpoint_path
    else:
        checkpoint_path = config.streaming.checkpoint_path

    _validate_checkpoint_not_file(
        checkpoint_path,
        project_root=config.project_root,
    )
    starting_offsets = args.starting_offsets or config.streaming.starting_offsets
    return config, checkpoint_path, starting_offsets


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


def _print_batch_summary(summary: BatchSummary) -> None:
    print(
        "batch_id={batch_id} input_count={input_count} valid_count={valid_count} "
        "invalid_count={invalid_count} mysql_inserted_count={mysql_inserted_count} "
        "kafka_published_count={kafka_published_count} "
        "prediction_time={prediction_time}".format(
            batch_id=summary.batch_id,
            input_count=summary.input_count,
            valid_count=summary.valid_count,
            invalid_count=summary.invalid_count,
            mysql_inserted_count=summary.mysql_inserted_count,
            kafka_published_count=summary.kafka_published_count,
            prediction_time=summary.prediction_time,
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


def _build_batch_callback(
    *,
    model: object,
    config: AppConfig,
    application_id: str,
):
    def _callback(batch_df, batch_id: int) -> None:
        summary = process_micro_batch(
            batch_df,
            batch_id,
            model=model,
            config=config,
            write_mysql=write_stream_predictions,
            publish_predictions=publish_prediction_messages,
        )
        _print_batch_summary(summary)

    return _callback


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    config: AppConfig | None = None
    spark: SparkSession | None = None
    query: object | None = None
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
        model = load_prediction_model(
            config.model.output_dir,
            config.model.model_version,
        )
        spark = (
            SparkSession.builder.appName(APP_NAME)
            .master(config.spark_master)
            .getOrCreate()
        )
        application_id = str(spark.sparkContext.applicationId)

        stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", config.kafka.bootstrap_servers)
            .option("subscribe", config.kafka.raw_topic)
            .option("startingOffsets", starting_offsets)
            .load()
        )
        writer = stream.writeStream.foreachBatch(
            _build_batch_callback(
                model=model,
                config=config,
                application_id=application_id,
            )
        ).option("checkpointLocation", checkpoint_path)
        if args.once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(
                processingTime=f"{config.streaming.trigger_interval_seconds} seconds"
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
        _stop_spark_quietly(spark)


if __name__ == "__main__":
    raise SystemExit(main())
