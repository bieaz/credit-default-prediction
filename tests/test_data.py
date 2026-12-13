import csv
from pathlib import Path

import pytest

from credit_default.data import read_raw_csv
from credit_default.schemas import RAW_CSV_SCHEMA


HEADER = [
    "",
    "SeriousDlqin2yrs",
    "RevolvingUtilizationOfUnsecuredLines",
    "age",
    "NumberOfTime30-59DaysPastDueNotWorse",
    "DebtRatio",
    "MonthlyIncome",
    "NumberOfOpenCreditLinesAndLoans",
    "NumberOfTimes90DaysLate",
    "NumberRealEstateLoansOrLines",
    "NumberOfTime60-89DaysPastDueNotWorse",
    "NumberOfDependents",
]


def _write_raw_csv(path: Path, labels: list[str]) -> Path:
    rows = [
        ["1", labels[0], "0.2", "45", "0", "0.3", "5000", "8", "0", "1", "0", "2"],
        ["2", labels[1], "0.8", "31", "1", "0.7", "", "12", "0", "0", "1", ""],
    ]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerows(rows)
    return path


def test_reader_uses_explicit_schema_and_names_blank_first_header_as_row_id(spark, tmp_path):
    source = _write_raw_csv(tmp_path / "training.csv", ["0", "1"])

    frame = read_raw_csv(spark, source.as_uri(), require_label=True)

    assert frame.schema == RAW_CSV_SCHEMA
    assert frame.columns[0] == "row_id"
    assert "_c0" not in frame.columns
    assert frame.count() == 2


def test_reader_allows_null_labels_when_label_is_not_required(spark, tmp_path):
    source = _write_raw_csv(tmp_path / "testing.csv", ["", ""])

    frame = read_raw_csv(spark, source.as_uri(), require_label=False)

    assert frame.count() == 2
    assert frame.filter("SeriousDlqin2yrs IS NULL").count() == 2


@pytest.mark.parametrize("invalid_label", ["", "2"])
def test_reader_rejects_null_or_invalid_labels_when_label_is_required(
    spark, tmp_path, invalid_label
):
    source = _write_raw_csv(tmp_path / "invalid.csv", [invalid_label, "0"])

    with pytest.raises(ValueError, match="SeriousDlqin2yrs"):
        read_raw_csv(spark, source.as_uri(), require_label=True)


def test_reader_treats_literal_na_as_null_without_losing_empty_nulls(spark, tmp_path):
    source = tmp_path / "na-values.csv"
    with source.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(HEADER)
        writer.writerow(["1", "0", "0.2", "45", "0", "0.3", "NA", "8", "0", "1", "0", "NA"])
        writer.writerow(["2", "1", "0.8", "31", "1", "0.7", "", "12", "0", "0", "1", ""])

    frame = read_raw_csv(spark, source.as_uri(), require_label=True)

    assert frame.count() == 2
    assert frame.filter("MonthlyIncome IS NULL").count() == 2
    assert frame.filter("NumberOfDependents IS NULL").count() == 2
