"""Explicit schemas shared by credit-default data and model code."""

from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

ID_COLUMN = "row_id"
LABEL_COLUMN = "SeriousDlqin2yrs"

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
