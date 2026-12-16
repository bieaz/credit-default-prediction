"""Explicit schemas shared by credit-default data and model code."""

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

ID_COLUMN = "row_id"
LABEL_COLUMN = "SeriousDlqin2yrs"

RAW_MESSAGE_SCHEMA_VERSION = "s4-v1"
PREDICTION_MESSAGE_SCHEMA_VERSION = "s4-v1"
KAFKA_TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss.SSSXXX"
RISK_BANDS = ("LOW", "MEDIUM", "HIGH")

RAW_CSV_SCHEMA = StructType(
    [
        StructField(ID_COLUMN, IntegerType(), True),
        StructField(LABEL_COLUMN, IntegerType(), True),
        StructField("RevolvingUtilizationOfUnsecuredLines", DoubleType(), True),
        StructField("age", IntegerType(), True),
        StructField("NumberOfTime30-59DaysPastDueNotWorse", IntegerType(), True),
        StructField("DebtRatio", DoubleType(), True),
        StructField("MonthlyIncome", DoubleType(), True),
        StructField("NumberOfOpenCreditLinesAndLoans", IntegerType(), True),
        StructField("NumberOfTimes90DaysLate", IntegerType(), True),
        StructField("NumberRealEstateLoansOrLines", IntegerType(), True),
        StructField("NumberOfTime60-89DaysPastDueNotWorse", IntegerType(), True),
        StructField("NumberOfDependents", IntegerType(), True),
    ]
)

RAW_COLUMNS = tuple(field.name for field in RAW_CSV_SCHEMA.fields)
FEATURE_COLUMNS = tuple(
    name for name in RAW_COLUMNS if name not in {ID_COLUMN, LABEL_COLUMN}
)

_RAW_CSV_FIELDS = {field.name: field for field in RAW_CSV_SCHEMA.fields}
RAW_MESSAGE_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), False),
        StructField("application_id", StringType(), False),
        StructField("event_time", StringType(), False),
        StructField("ingest_time", StringType(), False),
        *[
            StructField(
                column,
                _RAW_CSV_FIELDS[column].dataType,
                _RAW_CSV_FIELDS[column].nullable,
            )
            for column in FEATURE_COLUMNS
        ],
    ]
)
RAW_MESSAGE_COLUMNS = tuple(field.name for field in RAW_MESSAGE_SCHEMA.fields)

PREDICTION_MESSAGE_SCHEMA = StructType(
    [
        StructField("schema_version", StringType(), False),
        StructField("application_id", StringType(), False),
        StructField("event_time", StringType(), False),
        StructField("ingest_time", StringType(), False),
        StructField("prediction_time", StringType(), False),
        StructField("probability_default", DoubleType(), False),
        StructField("prediction", IntegerType(), False),
        StructField("risk_band", StringType(), False),
        StructField("model_version", StringType(), False),
    ]
)
PREDICTION_MESSAGE_COLUMNS = tuple(
    field.name for field in PREDICTION_MESSAGE_SCHEMA.fields
)


WINDOW_METRIC_COLUMNS = (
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
