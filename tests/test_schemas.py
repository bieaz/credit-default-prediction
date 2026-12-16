from pyspark.sql.types import DoubleType, IntegerType

from credit_default.schemas import (
    FEATURE_COLUMNS,
    ID_COLUMN,
    LABEL_COLUMN,
    RAW_CSV_SCHEMA,
)


def test_raw_csv_schema_has_exact_fields_and_types():
    expected = [
        ("row_id", IntegerType()),
        ("SeriousDlqin2yrs", IntegerType()),
        ("RevolvingUtilizationOfUnsecuredLines", DoubleType()),
        ("age", IntegerType()),
        ("NumberOfTime30-59DaysPastDueNotWorse", IntegerType()),
        ("DebtRatio", DoubleType()),
        ("MonthlyIncome", DoubleType()),
        ("NumberOfOpenCreditLinesAndLoans", IntegerType()),
        ("NumberOfTimes90DaysLate", IntegerType()),
        ("NumberRealEstateLoansOrLines", IntegerType()),
        ("NumberOfTime60-89DaysPastDueNotWorse", IntegerType()),
        ("NumberOfDependents", IntegerType()),
    ]

    assert [(field.name, field.dataType) for field in RAW_CSV_SCHEMA.fields] == expected


def test_feature_columns_exclude_identifier_and_label():
    assert ID_COLUMN not in FEATURE_COLUMNS
    assert LABEL_COLUMN not in FEATURE_COLUMNS
    assert len(FEATURE_COLUMNS) == 10

from pyspark.sql import functions as F
from pyspark.sql.types import StringType

from credit_default.schemas import (
    KAFKA_TIMESTAMP_FORMAT,
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA,
    RAW_MESSAGE_SCHEMA_VERSION,
    RISK_BANDS,
    WINDOW_METRIC_COLUMNS,
)


def test_message_contract_constants_are_versioned():
    assert RAW_MESSAGE_SCHEMA_VERSION == "s4-v1"
    assert PREDICTION_MESSAGE_SCHEMA_VERSION == "s4-v1"
    assert KAFKA_TIMESTAMP_FORMAT == "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
    assert RISK_BANDS == ("LOW", "MEDIUM", "HIGH")


def test_raw_message_contract_excludes_label_and_internal_fields():
    assert RAW_MESSAGE_COLUMNS == (
        "schema_version",
        "application_id",
        "event_time",
        "ingest_time",
        *FEATURE_COLUMNS,
    )
    for forbidden in (
        ID_COLUMN,
        LABEL_COLUMN,
        "dataset_split",
        "class_weight",
        "total_past_due",
        "income_per_person",
        "has_income",
        "has_dependents",
    ):
        assert forbidden not in RAW_MESSAGE_COLUMNS


def test_raw_message_feature_types_match_raw_csv_schema(spark):
    raw_types = {field.name: field.dataType for field in RAW_CSV_SCHEMA.fields}
    message_types = {field.name: field.dataType for field in RAW_MESSAGE_SCHEMA.fields}
    for column in FEATURE_COLUMNS:
        assert message_types[column] == raw_types[column]


def test_raw_message_metadata_types_and_nullability():
    fields = {field.name: field for field in RAW_MESSAGE_SCHEMA.fields}
    assert list(fields) == list(RAW_MESSAGE_COLUMNS)
    assert all(field.nullable is False for field in fields.values() if field.name not in FEATURE_COLUMNS)
    for name in ("schema_version", "application_id", "event_time", "ingest_time"):
        assert isinstance(fields[name].dataType, StringType)
        assert fields[name].nullable is False


def test_prediction_message_schema_types_and_nullability():
    fields = {field.name: field for field in PREDICTION_MESSAGE_SCHEMA.fields}
    assert list(fields) == list(PREDICTION_MESSAGE_COLUMNS)
    assert all(field.nullable is False for field in fields.values())
    assert isinstance(fields["probability_default"].dataType, DoubleType)
    assert isinstance(fields["prediction"].dataType, IntegerType)
    for name in (
        "schema_version",
        "application_id",
        "event_time",
        "ingest_time",
        "prediction_time",
        "risk_band",
        "model_version",
    ):
        assert isinstance(fields[name].dataType, StringType)


def test_kafka_timestamp_format_parses_offset_and_utc(spark):
    frame = spark.createDataFrame(
        [("2026-12-13T10:00:00.000+08:00",), ("2026-12-13T02:00:00.000Z",)],
        ["ts"],
    ).select(F.to_timestamp("ts", KAFKA_TIMESTAMP_FORMAT).alias("parsed"))
    parsed = [row.parsed for row in frame.collect()]
    assert len(parsed) == 2
    assert all(value is not None for value in parsed)
    assert parsed[0] == parsed[1]

def test_window_metric_columns_have_fixed_order():
    assert WINDOW_METRIC_COLUMNS == (
        "window_start",
        "window_end",
        "model_version",
        "event_count",
        "default_count",
        "avg_probability_default",
        "low_risk_count",
        "medium_risk_count",
        "high_risk_count",
    )
