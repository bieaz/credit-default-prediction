"""Deterministic test-set reader and simulated event builders for S4 replay."""

from __future__ import annotations

import csv
import json
import math
import random
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from pyspark.sql.types import DoubleType, IntegerType

from credit_default.config import ReplayConfig
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_CSV_SCHEMA,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA_VERSION,
)

_EXPECTED_HEADER = ["", LABEL_COLUMN, *FEATURE_COLUMNS]
_EXPECTED_COLUMN_COUNT = len(_EXPECTED_HEADER)
_FEATURE_FIELDS = {field.name: field for field in RAW_CSV_SCHEMA.fields}


@dataclass(frozen=True)
class ReplayRow:
    row_id: int
    features: Mapping[str, int | float | None]


def _parse_int(value: str, *, line_number: int, column_name: str) -> int:
    try:
        return int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(
            f"CSV line {line_number} column {column_name}: expected an integer"
        ) from exc


def _parse_feature(
    column_name: str,
    value: str,
    *,
    line_number: int,
) -> int | float | None:
    text = value.strip()
    if text == "" or text == "NA":
        return None
    data_type = _FEATURE_FIELDS[column_name].dataType
    if isinstance(data_type, IntegerType):
        return _parse_int(text, line_number=line_number, column_name=column_name)
    if isinstance(data_type, DoubleType):
        try:
            parsed = float(text)
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"CSV line {line_number} column {column_name}: expected a float"
            ) from exc
        if not math.isfinite(parsed):
            raise ValueError(
                f"CSV line {line_number} column {column_name}: expected a finite float"
            )
        return parsed
    raise ValueError(
        f"CSV line {line_number} column {column_name}: unsupported schema type"
    )


def load_test_rows(path: str | Path) -> list[ReplayRow]:
    """Load synthetic/test rows while never parsing or retaining the label column."""
    csv_path = Path(path)
    rows: list[ReplayRow] = []
    with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise ValueError("input CSV is empty") from exc
        except csv.Error as exc:
            raise ValueError("input CSV header could not be parsed") from exc
        if header != _EXPECTED_HEADER:
            raise ValueError("CSV header at line 1 does not match the expected contract")

        try:
            for row in reader:
                line_number = reader.line_num
                if len(row) != _EXPECTED_COLUMN_COUNT:
                    raise ValueError(
                        f"CSV line {line_number} has {len(row)} columns; "
                        f"expected {_EXPECTED_COLUMN_COUNT}"
                    )
                row_id = _parse_int(
                    row[0].strip(),
                    line_number=line_number,
                    column_name=ID_COLUMN,
                )
                features = {
                    column: _parse_feature(
                        column,
                        row[index],
                        line_number=line_number,
                    )
                    for index, column in enumerate(FEATURE_COLUMNS, start=2)
                }
                rows.append(ReplayRow(row_id=row_id, features=features))
        except csv.Error as exc:
            raise ValueError(
                f"CSV line {reader.line_num}: input could not be parsed"
            ) from exc

    if not rows:
        raise ValueError("input CSV has no data rows")
    return rows


def application_id_for_row(row_id: int) -> str:
    return f"cs-test-{row_id}"


def _require_aware_datetime(value: datetime, field_name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{field_name} must be a timezone-aware datetime")
    try:
        offset = value.utcoffset()
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be a valid timezone-aware datetime") from exc
    if value.tzinfo is None or offset is None:
        raise ValueError(f"{field_name} must be a timezone-aware datetime")
    return value


def format_kafka_timestamp(value: datetime) -> str:
    aware = _require_aware_datetime(value, "timestamp")
    formatted = aware.isoformat(timespec="milliseconds")
    if formatted.endswith("+00:00"):
        return f"{formatted[:-6]}Z"
    return formatted


class EventTimeGenerator:
    def __init__(self, config: ReplayConfig) -> None:
        self._config = config
        self._rng = random.Random(config.random_seed)

    def next(self, sequence: int) -> datetime:
        if isinstance(sequence, bool) or not isinstance(sequence, int) or sequence < 0:
            raise ValueError("sequence must be a non-negative integer")
        random_value = self._rng.random()
        injected_late_delay = (
            self._config.late_event_delay_seconds
            if random_value < self._config.late_event_probability
            else 0
        )
        return (
            self._config.start_time
            + timedelta(milliseconds=sequence * self._config.event_interval_ms)
            - timedelta(seconds=injected_late_delay)
        )


def build_raw_event(
    row: ReplayRow,
    *,
    event_time: datetime,
    ingest_time: datetime,
) -> dict[str, object]:
    event: dict[str, object] = {
        "schema_version": RAW_MESSAGE_SCHEMA_VERSION,
        "application_id": application_id_for_row(row.row_id),
        "event_time": format_kafka_timestamp(event_time),
        "ingest_time": format_kafka_timestamp(ingest_time),
    }
    for column in FEATURE_COLUMNS:
        if column not in row.features:
            raise ValueError(f"missing feature column: {column}")
        event[column] = row.features[column]
    return {column: event[column] for column in RAW_MESSAGE_COLUMNS}


def encode_raw_record(event: Mapping[str, object]) -> tuple[bytes, bytes]:
    application_id = event.get("application_id")
    if not isinstance(application_id, str) or not application_id:
        raise ValueError("raw event application_id must be a non-empty string")
    try:
        value = json.dumps(
            dict(event),
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ValueError("raw event cannot be encoded as strict JSON") from exc
    return application_id.encode("utf-8"), value
