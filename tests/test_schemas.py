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
