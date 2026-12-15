from __future__ import annotations

import csv
import subprocess
import zipfile
from pathlib import Path

import pytest
from pyspark.sql import DataFrame, SparkSession

from credit_default.cleaning import CLEANING_FLAG_COLUMNS
from credit_default.config import load_config, mysql_environ
from credit_default.eda import EDA_TABLE_NAMES
from credit_default.schemas import RAW_COLUMNS
from credit_default.splitting import SPLIT_COLUMN
from jobs import batch_eda

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _write_raw_csv(path: Path) -> None:
    normal = {
        "row_id": 1,
        "SeriousDlqin2yrs": 0,
        "RevolvingUtilizationOfUnsecuredLines": 0.5,
        "age": 40,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 1000.0,
        "MonthlyIncome": 5000.0,
        "NumberOfOpenCreditLinesAndLoans": 5,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    }
    duplicate = {**normal, "row_id": 2}
    changed = {
        **normal,
        "row_id": 3,
        "SeriousDlqin2yrs": 1,
        "MonthlyIncome": -1.0,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(RAW_COLUMNS))
        writer.writeheader()
        writer.writerows([normal, duplicate, changed])


def _write_config(path: Path, raw_path: Path, cleaned_path: Path) -> Path:
    path.write_text(
        "\n".join(
            [
                "app_env: test",
                "spark:",
                "  master: local[2]",
                "paths:",
                f"  raw_training: {raw_path}",
                "  raw_test: data/raw/give-me-some-credit/cs-test.csv",
                f"  cleaned_data: {cleaned_path}",
                "  replay_data: data/replay",
                "split:",
                "  seed: 42",
                "  train_ratio: 0.98",
                "  validation_ratio: 0.01",
                "  test_ratio: 0.01",
                "mysql:",
                "  host: 127.0.0.1",
                "  port: 3306",
                "  database: credit_default",
                "  user: credit_user",
            ]
        ),
        encoding="utf-8",
    )
    return path


@pytest.fixture
def batch_config(tmp_path: Path):
    raw_path = tmp_path / "raw.csv"
    _write_raw_csv(raw_path)
    config_path = _write_config(
        tmp_path / "config.yaml",
        raw_path,
        tmp_path / "default-cleaned",
    )
    return load_config(
        config_path=config_path,
        environ={"MYSQL_PASSWORD": "secret"},
    )


def test_run_batch_writes_cleaned_parquet_eda_outputs_and_mysql(
    spark: SparkSession, tmp_path: Path, batch_config, monkeypatch
) -> None:
    written_counts: dict[str, int] = {}
    written_modes: dict[str, str] = {}
    physical_to_logical = {
        physical: logical for logical, physical in EDA_TABLE_NAMES.items()
    }

    def fake_write_dataframe(
        df: DataFrame, table_name: str, mode: str, config
    ) -> None:
        written_counts[table_name] = int(df.count())
        written_modes[table_name] = mode

    def fake_read_table(spark_session: SparkSession, table_name: str, config):
        return spark_session.range(written_counts[table_name]).toDF("row_count")

    monkeypatch.setattr(batch_eda, "write_dataframe", fake_write_dataframe)
    monkeypatch.setattr(batch_eda, "read_table", fake_read_table)

    result = batch_eda.run_batch(
        spark,
        batch_config,
        cleaned_output=(tmp_path / "cleaned").as_uri(),
        figure_dir=tmp_path / "figures",
        summary_path=tmp_path / "reports" / "eda_summary.json",
    )

    assert result["raw_row_count"] == 3
    assert result["cleaned_row_count"] == 2
    assert result["removed_duplicate_count"] == 1
    persisted = spark.read.parquet((tmp_path / "cleaned").as_uri())
    assert persisted.count() == 2
    assert persisted.columns == [
        *RAW_COLUMNS,
        *CLEANING_FLAG_COLUMNS,
        SPLIT_COLUMN,
    ]
    assert set(written_counts) == set(EDA_TABLE_NAMES.values())
    assert set(written_modes.values()) == {"overwrite"}
    assert result["mysql_readback_counts"] == {
        physical_to_logical[table_name]: count
        for table_name, count in written_counts.items()
    }
    assert result["parquet_row_count"] == 2
    assert result["figure_count"] == 4
    assert (tmp_path / "reports" / "eda_summary.json").is_file()
    assert len(list((tmp_path / "figures").glob("*.png"))) == 4


def test_run_batch_raises_when_mysql_readback_count_differs(
    spark: SparkSession, tmp_path: Path, batch_config, monkeypatch
) -> None:
    written_counts: dict[str, int] = {}

    def fake_write_dataframe(
        df: DataFrame, table_name: str, mode: str, config
    ) -> None:
        written_counts[table_name] = int(df.count())

    def fake_read_table(spark_session: SparkSession, table_name: str, config):
        count = written_counts[table_name]
        if table_name == "eda_column_profile":
            count -= 1
        return spark_session.range(count).toDF("row_count")

    monkeypatch.setattr(batch_eda, "write_dataframe", fake_write_dataframe)
    monkeypatch.setattr(batch_eda, "read_table", fake_read_table)

    with pytest.raises(RuntimeError, match="readback"):
        batch_eda.run_batch(
            spark,
            batch_config,
            cleaned_output=(tmp_path / "cleaned").as_uri(),
            figure_dir=tmp_path / "figures",
            summary_path=tmp_path / "summary.json",
        )


def test_mysql_environment_mapping_keeps_local_master() -> None:
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ=mysql_environ(
            {"SPARK_MASTER": "yarn", "MYSQL_HOST": "db", "MYSQL_PASSWORD": "secret"}
        ),
    )

    assert config.spark_master == "local[2]"
    assert config.mysql.host == "db"


def test_batch_scripts_are_valid_and_show_usage() -> None:
    subprocess.run(
        ["bash", "-n", "scripts/run_batch_eda.sh", "scripts/package_src.sh"],
        cwd=PROJECT_ROOT,
        check=True,
    )
    help_result = subprocess.run(
        ["bash", "scripts/run_batch_eda.sh", "--help"],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    assert "configs/local.yaml" in help_result.stdout
    assert "configs/yarn.yaml" in help_result.stdout


def test_run_batch_script_sets_pythonpath_before_loading_config() -> None:
    script = (PROJECT_ROOT / "scripts" / "run_batch_eda.sh").read_text(encoding="utf-8")

    assert script.index('export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"') < script.index(
        "from credit_default.config import load_config"
    )
    assert script.index('export PYTHONPATH="$ROOT_DIR/src') < script.index(
        "from credit_default.config import load_config"
    )


def test_package_src_creates_top_level_package() -> None:
    subprocess.run(["bash", "scripts/package_src.sh"], cwd=PROJECT_ROOT, check=True)
    archive = PROJECT_ROOT / "dist" / "credit_default_src.zip"
    assert archive.is_file()
    with zipfile.ZipFile(archive) as handle:
        names = handle.namelist()
    assert "credit_default/__init__.py" in names
    assert "credit_default/cleaning.py" in names
    assert all(not name.startswith("src/") for name in names)
