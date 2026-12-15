import csv
import json
import math
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from credit_default.config import ReplayConfig
from credit_default.replay import (
    EventTimeGenerator,
    ReplayRow,
    application_id_for_row,
    build_raw_event,
    encode_raw_record,
    format_kafka_timestamp,
    load_test_rows,
)
from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA_VERSION,
)

HEADER = ["", LABEL_COLUMN, *FEATURE_COLUMNS]
FEATURE_VALUES = [
    "0.25",
    "35",
    "0",
    "0.4",
    "5000",
    "5",
    "0",
    "1",
    "0",
    "2",
]


def _write_fixture(
    path: Path,
    *,
    row_id: str = "1",
    label: str = "1",
    income: str = "5000",
    header: list[str] | None = None,
    feature_values: list[str] | None = None,
) -> Path:
    values = list(FEATURE_VALUES if feature_values is None else feature_values)
    values[FEATURE_COLUMNS.index("MonthlyIncome")] = income
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER if header is None else header)
        writer.writerow([row_id, label, *values])
    return path


def _aware() -> datetime:
    return datetime.fromisoformat("2026-12-13T10:00:00+08:00")


def _row(row_id: int = 1) -> ReplayRow:
    return ReplayRow(
        row_id=row_id,
        features={
            name: (0.25 if name in {"RevolvingUtilizationOfUnsecuredLines", "DebtRatio"} else 1)
            for name in FEATURE_COLUMNS
        },
    )


def test_load_test_rows_ignores_label_values_and_maps_na_to_none(tmp_path):
    rows = load_test_rows(_write_fixture(tmp_path / "synthetic.csv", label="1", income="NA"))

    assert rows[0].row_id == 1
    assert rows[0].features["MonthlyIncome"] is None
    assert isinstance(rows[0].features["DebtRatio"], float)
    assert isinstance(rows[0].features["age"], int)
    assert LABEL_COLUMN not in rows[0].features
    event = build_raw_event(rows[0], event_time=_aware(), ingest_time=_aware())
    assert list(event) == list(RAW_MESSAGE_COLUMNS)
    assert event["schema_version"] == RAW_MESSAGE_SCHEMA_VERSION
    assert event["application_id"] == "cs-test-1"
    assert LABEL_COLUMN not in event


def test_load_test_rows_accepts_utf8_bom_and_empty_feature_as_none(tmp_path):
    path = tmp_path / "bom.csv"
    values = list(FEATURE_VALUES)
    values[FEATURE_COLUMNS.index("MonthlyIncome")] = ""
    with path.open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerow(["7", "", *values])

    rows = load_test_rows(path)

    assert rows == [
        ReplayRow(
            row_id=7,
            features={
                column: (
                    None
                    if column == "MonthlyIncome"
                    else (
                        float(value)
                        if column
                        in {
                            "RevolvingUtilizationOfUnsecuredLines",
                            "DebtRatio",
                            "MonthlyIncome",
                        }
                        else int(value)
                    )
                )
                for column, value in zip(FEATURE_COLUMNS, values)
            },
        )
    ]


def test_load_test_rows_rejects_empty_csv(tmp_path):
    for name, contents in (
        ("empty.csv", ""),
        ("header_only.csv", f"{','.join(HEADER)}\n"),
    ):
        path = tmp_path / name
        path.write_text(contents, encoding="utf-8")
        with pytest.raises(ValueError):
            load_test_rows(path)


def test_load_test_rows_rejects_bad_header(tmp_path):
    path = _write_fixture(tmp_path / "bad-header.csv", header=["wrong", *HEADER[1:]])

    with pytest.raises(ValueError, match="header"):
        load_test_rows(path)


@pytest.mark.parametrize(
    ("row", "expected_text"),
    [
        (["1", "SECRET_LABEL", *FEATURE_VALUES[:-1]], "line 2"),
        (["1", "SECRET_LABEL", *FEATURE_VALUES, "extra"], "line 2"),
    ],
)
def test_load_test_rows_rejects_wrong_column_count_without_leaking_label(
    tmp_path, row, expected_text
):
    path = _write_fixture(tmp_path / "bad-width.csv")
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerow(row)

    with pytest.raises(ValueError) as error:
        load_test_rows(path)

    assert expected_text in str(error.value)
    assert "SECRET_LABEL" not in str(error.value)


@pytest.mark.parametrize(
    ("column", "bad_value"),
    [
        ("age", "not-an-int"),
        ("DebtRatio", "not-a-float"),
        ("DebtRatio", "NaN"),
        ("DebtRatio", "Infinity"),
    ],
)
def test_load_test_rows_rejects_invalid_feature_values(tmp_path, column, bad_value):
    values = list(FEATURE_VALUES)
    values[FEATURE_COLUMNS.index(column)] = bad_value
    path = _write_fixture(
        tmp_path / f"bad-{column}.csv",
        label="SECRET_LABEL",
        feature_values=values,
    )

    with pytest.raises(ValueError) as error:
        load_test_rows(path)

    message = str(error.value)
    assert "line 2" in message
    assert column in message
    assert "SECRET_LABEL" not in message


def test_load_test_rows_rejects_invalid_row_id_without_leaking_label(tmp_path):
    path = _write_fixture(
        tmp_path / "bad-row-id.csv",
        row_id="not-an-int",
        label="SECRET_LABEL",
    )

    with pytest.raises(ValueError) as error:
        load_test_rows(path)

    message = str(error.value)
    assert "line 2" in message
    assert "row_id" in message
    assert "SECRET_LABEL" not in message


def test_event_time_formula_and_late_injection():
    config = ReplayConfig(
        start_time=datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
        event_interval_ms=1000,
        late_event_probability=1.0,
        late_event_delay_seconds=120,
        random_seed=42,
        rate_per_second=0.0,
    )
    event_time = EventTimeGenerator(config).next(5)
    assert event_time == datetime.fromisoformat("2026-12-13T09:58:05+08:00")


def test_event_time_probability_zero_never_injects_delay():
    config = ReplayConfig(
        start_time=datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
        event_interval_ms=500,
        late_event_probability=0.0,
        late_event_delay_seconds=120,
        random_seed=7,
    )
    assert EventTimeGenerator(config).next(3) == datetime.fromisoformat(
        "2026-12-13T10:00:01.500+08:00"
    )


def test_event_time_generator_consumes_one_random_value_per_sequence():
    config = ReplayConfig(
        start_time=datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
        event_interval_ms=1000,
        late_event_probability=0.5,
        late_event_delay_seconds=30,
        random_seed=42,
    )
    generator = EventTimeGenerator(config)
    expected_rng = random.Random(42)
    for sequence in range(8):
        should_be_late = expected_rng.random() < config.late_event_probability
        expected = config.start_time + timedelta(milliseconds=sequence * 1000)
        if should_be_late:
            expected -= timedelta(seconds=30)
        assert generator.next(sequence) == expected


def test_event_time_same_seed_is_reproducible_and_negative_sequence_rejected():
    config = ReplayConfig(random_seed=99, late_event_probability=0.5)
    first = [EventTimeGenerator(config).next(i) for i in range(4)]
    second = [EventTimeGenerator(config).next(i) for i in range(4)]
    assert first == second

    with pytest.raises(ValueError):
        EventTimeGenerator(config).next(-1)


def test_build_raw_event_has_exact_contract_and_no_leakage():
    event = build_raw_event(_row(), event_time=_aware(), ingest_time=_aware())

    assert list(event) == list(RAW_MESSAGE_COLUMNS)
    assert event["schema_version"] == RAW_MESSAGE_SCHEMA_VERSION
    assert event["application_id"] == "cs-test-1"
    assert event["event_time"] == "2026-12-13T10:00:00.000+08:00"
    assert event["ingest_time"] == "2026-12-13T10:00:00.000+08:00"
    assert ID_COLUMN not in event
    assert LABEL_COLUMN not in event
    assert "total_past_due" not in event


def test_build_raw_event_ignores_unexpected_feature_keys():
    row = ReplayRow(
        row_id=2,
        features={**_row(2).features, "total_past_due": 999, LABEL_COLUMN: 1},
    )

    event = build_raw_event(row, event_time=_aware(), ingest_time=_aware())

    assert list(event) == list(RAW_MESSAGE_COLUMNS)
    assert "total_past_due" not in event
    assert LABEL_COLUMN not in event


def test_format_timestamp_rejects_naive_datetime():
    with pytest.raises(ValueError):
        format_kafka_timestamp(datetime(2026, 12, 13, 10, 0, 0))


def test_format_timestamp_uses_millisecond_precision_and_timezone_suffix():
    assert format_kafka_timestamp(
        datetime(2026, 12, 13, 2, 0, 0, 123456, tzinfo=timezone.utc)
    ) == "2026-12-13T02:00:00.123Z"
    assert format_kafka_timestamp(
        datetime.fromisoformat("2026-12-13T10:00:00.987654+08:00")
    ) == "2026-12-13T10:00:00.987+08:00"


def test_application_id_fixed_format():
    assert application_id_for_row(123) == "cs-test-123"


def test_encode_raw_record_uses_key_and_compact_json():
    event = build_raw_event(_row(3), event_time=_aware(), ingest_time=_aware())

    key, value = encode_raw_record(event)

    assert key == b"cs-test-3"
    assert json.loads(value.decode("utf-8")) == event
    assert b": " not in value
    assert b", " not in value


@pytest.mark.parametrize("bad_value", [float("nan"), math.inf, -math.inf])
def test_encode_raw_record_rejects_non_finite_numbers(bad_value):
    event = build_raw_event(_row(), event_time=_aware(), ingest_time=_aware())
    event["DebtRatio"] = bad_value

    with pytest.raises(ValueError):
        encode_raw_record(event)
