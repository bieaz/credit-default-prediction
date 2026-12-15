#!/usr/bin/env python3
"""Minimal Spark Structured Streaming Kafka connector smoke job for S4."""

from __future__ import annotations

import argparse
from pathlib import Path
from typing import Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Read a Kafka smoke topic through Spark Structured Streaming and write Parquet."
    )
    parser.add_argument("--bootstrap-servers", required=True)
    parser.add_argument("--topic", required=True)
    parser.add_argument("--checkpoint-path", required=True)
    parser.add_argument("--output-path", required=True)
    parser.add_argument(
        "--starting-offsets",
        choices=("earliest", "latest"),
        default="earliest",
        help="Kafka startingOffsets used only when the checkpoint has no prior offsets.",
    )
    return parser


def run_smoke(args: argparse.Namespace) -> tuple[str, int]:
    spark = (
        SparkSession.builder.appName("s4-kafka-connector-smoke")
        .getOrCreate()
    )
    try:
        stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", args.bootstrap_servers)
            .option("subscribe", args.topic)
            .option("startingOffsets", args.starting_offsets)
            .load()
        )
        selected = stream.select(
            F.col("value").cast("string").alias("value"),
            F.col("topic").cast("string").alias("topic"),
            F.col("partition").cast("int").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("timestampType").cast("string").alias("kafka_timestamp_type"),
        )
        query = (
            selected.writeStream.format("parquet")
            .option("checkpointLocation", args.checkpoint_path)
            .option("path", args.output_path)
            .trigger(availableNow=True)
            .start()
        )
        query.awaitTermination()
        exception = query.exception()
        if exception is not None:
            raise RuntimeError(f"Kafka smoke streaming query failed: {exception}")

        smoke_rows = int(spark.read.parquet(args.output_path).count())
        application_id = str(spark.sparkContext.applicationId)
        print(f"application_id={application_id}")
        print(f"smoke_rows={smoke_rows}")
        print(f"output_path={args.output_path}")
        print(f"checkpoint_path={args.checkpoint_path}")
        return application_id, smoke_rows
    finally:
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    Path(args.checkpoint_path)
    run_smoke(args)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
