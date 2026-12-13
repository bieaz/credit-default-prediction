import json

from pyspark.sql import functions as F

from credit_default.config import SplitConfig
from credit_default.reporting import build_s1_report, write_s1_report
from credit_default.schemas import ID_COLUMN, LABEL_COLUMN, RAW_CSV_SCHEMA


SPLIT_CONFIG = SplitConfig(
    seed=42,
    train_ratio=0.70,
    validation_ratio=0.15,
    test_ratio=0.15,
)


def _frame(spark, row_count: int, *, labels: bool):
    label = (F.col("id") % 10 == 0).cast("int") if labels else F.lit(None).cast("int")
    return spark.range(1, row_count + 1).select(
        F.col("id").cast("int").alias(ID_COLUMN),
        label.alias(LABEL_COLUMN),
        F.lit(0.2).cast("double").alias("RevolvingUtilizationOfUnsecuredLines"),
        F.lit(45).cast("int").alias("age"),
        F.lit(0).cast("int").alias("NumberOfTime30-59DaysPastDueNotWorse"),
        F.lit(0.3).cast("double").alias("DebtRatio"),
        F.lit(5000.0).cast("double").alias("MonthlyIncome"),
        F.lit(8).cast("int").alias("NumberOfOpenCreditLinesAndLoans"),
        F.lit(0).cast("int").alias("NumberOfTimes90DaysLate"),
        F.lit(1).cast("int").alias("NumberRealEstateLoansOrLines"),
        F.lit(0).cast("int").alias("NumberOfTime60-89DaysPastDueNotWorse"),
        F.lit(2).cast("int").alias("NumberOfDependents"),
    ).select(*[field.name for field in RAW_CSV_SCHEMA.fields])


def test_report_has_schema_quality_and_split_evidence(spark):
    train = _frame(spark, 400, labels=True)
    test = _frame(spark, 20, labels=False)

    report = build_s1_report(train, test, SPLIT_CONFIG)

    assert set(report) == {"schema", "training", "testing", "split"}
    assert report["schema"]["id_column"] == ID_COLUMN
    assert report["schema"]["label_column"] == LABEL_COLUMN
    assert len(report["schema"]["columns"]) == 12
    assert report["training"]["quality"]["row_count"] == 400
    assert report["training"]["quality"]["label_counts"] == {"0": 360, "1": 40}
    assert report["testing"]["quality"]["row_count"] == 20
    assert report["testing"]["label_absent_by_design"] is True
    partitions = report["split"]["partitions"]
    assert set(partitions) == {"train", "validation", "test"}
    assert sum(part["row_count"] for part in partitions.values()) == 400
    assert all(0.0 <= part["positive_rate"] <= 1.0 for part in partitions.values())
    assert report["split"]["config"]["seed"] == 42


def test_write_report_creates_stable_utf8_json(tmp_path):
    report = {
        "testing": {"label_absent_by_design": True},
        "schema": {"id_column": "row_id", "说明": "中文"},
    }
    output = tmp_path / "nested" / "profile.json"

    write_s1_report(report, output)

    text = output.read_text(encoding="utf-8")
    assert text.endswith("\n")
    assert json.loads(text) == report
    assert text.index('"schema"') < text.index('"testing"')
