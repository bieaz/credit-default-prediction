from pyspark.sql import Row

from credit_default.quality import DataQualityReport, profile_dataframe
from credit_default.schemas import RAW_CSV_SCHEMA


def test_profile_counts_quality_issues_without_using_row_id_for_duplicates(spark):
    rows = [
        Row(
            row_id=1,
            SeriousDlqin2yrs=0,
            RevolvingUtilizationOfUnsecuredLines=0.2,
            age=45,
            **{
                "NumberOfTime30-59DaysPastDueNotWorse": 0,
                "DebtRatio": 0.3,
                "MonthlyIncome": 5000.0,
                "NumberOfOpenCreditLinesAndLoans": 8,
                "NumberOfTimes90DaysLate": 0,
                "NumberRealEstateLoansOrLines": 1,
                "NumberOfTime60-89DaysPastDueNotWorse": 0,
                "NumberOfDependents": 2,
            },
        ),
        Row(
            row_id=2,
            SeriousDlqin2yrs=0,
            RevolvingUtilizationOfUnsecuredLines=0.2,
            age=45,
            **{
                "NumberOfTime30-59DaysPastDueNotWorse": 0,
                "DebtRatio": 0.3,
                "MonthlyIncome": 5000.0,
                "NumberOfOpenCreditLinesAndLoans": 8,
                "NumberOfTimes90DaysLate": 0,
                "NumberRealEstateLoansOrLines": 1,
                "NumberOfTime60-89DaysPastDueNotWorse": 0,
                "NumberOfDependents": 2,
            },
        ),
        Row(
            row_id=3,
            SeriousDlqin2yrs=1,
            RevolvingUtilizationOfUnsecuredLines=-0.1,
            age=17,
            **{
                "NumberOfTime30-59DaysPastDueNotWorse": 96,
                "DebtRatio": 0.5,
                "MonthlyIncome": -10.0,
                "NumberOfOpenCreditLinesAndLoans": 5,
                "NumberOfTimes90DaysLate": 98,
                "NumberRealEstateLoansOrLines": 0,
                "NumberOfTime60-89DaysPastDueNotWorse": 0,
                "NumberOfDependents": 0,
            },
        ),
        Row(
            row_id=4,
            SeriousDlqin2yrs=None,
            RevolvingUtilizationOfUnsecuredLines=0.4,
            age=110,
            **{
                "NumberOfTime30-59DaysPastDueNotWorse": 0,
                "DebtRatio": 0.2,
                "MonthlyIncome": None,
                "NumberOfOpenCreditLinesAndLoans": 3,
                "NumberOfTimes90DaysLate": 0,
                "NumberRealEstateLoansOrLines": 0,
                "NumberOfTime60-89DaysPastDueNotWorse": 96,
                "NumberOfDependents": None,
            },
        ),
        Row(
            row_id=5,
            SeriousDlqin2yrs=2,
            RevolvingUtilizationOfUnsecuredLines=0.3,
            age=45,
            **{
                "NumberOfTime30-59DaysPastDueNotWorse": 0,
                "DebtRatio": 0.3,
                "MonthlyIncome": 0.0,
                "NumberOfOpenCreditLinesAndLoans": 8,
                "NumberOfTimes90DaysLate": 0,
                "NumberRealEstateLoansOrLines": 0,
                "NumberOfTime60-89DaysPastDueNotWorse": 0,
                "NumberOfDependents": 2,
            },
        ),
    ]
    frame = spark.createDataFrame(rows, schema=RAW_CSV_SCHEMA)

    report = profile_dataframe(frame)

    assert isinstance(report, DataQualityReport)
    assert report.row_count == 5
    assert report.distinct_row_id_count == 5
    assert report.duplicate_row_count == 1
    assert report.null_counts["SeriousDlqin2yrs"] == 1
    assert report.null_counts["MonthlyIncome"] == 1
    assert report.null_counts["NumberOfDependents"] == 1
    assert report.label_counts == {"0": 2, "1": 1, "2": 1}
    assert report.invalid_label_count == 1
    assert report.age_out_of_range_count == 2
    assert report.nonpositive_monthly_income_count == 2
    assert report.negative_revolving_utilization_count == 1
    assert report.special_past_due_code_count == 2
    assert frame.schema == RAW_CSV_SCHEMA


def test_report_to_dict_is_json_compatible():
    report = DataQualityReport(
        row_count=1,
        distinct_row_id_count=1,
        duplicate_row_count=0,
        null_counts={"MonthlyIncome": 1},
        label_counts={"0": 1},
        invalid_label_count=0,
        age_out_of_range_count=0,
        nonpositive_monthly_income_count=0,
        negative_revolving_utilization_count=0,
        special_past_due_code_count=0,
    )

    assert report.to_dict()["label_counts"] == {"0": 1}
    assert report.to_dict()["row_count"] == 1
