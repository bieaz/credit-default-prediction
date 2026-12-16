from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

import credit_default.mysql_io as mysql_io
from credit_default.config import MySQLConfig
from credit_default.mysql_io import (
    jdbc_options,
    jdbc_url,
    read_table,
    validate_table_name,
    write_dataframe,
)
from credit_default.schemas import (
    PREDICTION_MESSAGE_COLUMNS,
    PREDICTION_MESSAGE_SCHEMA,
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    WINDOW_METRIC_COLUMNS,
)


def _mysql_config(password: str = "") -> MySQLConfig:
    return MySQLConfig(
        host="127.0.0.1",
        port=3306,
        database="credit_default",
        user="credit_user",
        password=password,
    )


def test_jdbc_url_uses_mysql8_connection_options() -> None:
    assert jdbc_url(_mysql_config()) == (
        "jdbc:mysql://127.0.0.1:3306/credit_default"
        "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia%2FShanghai"
    )


def test_jdbc_options_include_credentials_and_driver() -> None:
    options = jdbc_options(_mysql_config(password="secret"))

    assert options == {
        "url": (
            "jdbc:mysql://127.0.0.1:3306/credit_default"
            "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia%2FShanghai"
        ),
        "user": "credit_user",
        "password": "secret",
        "driver": "com.mysql.cj.jdbc.Driver",
    }


@pytest.mark.parametrize("table_name", ["eda; DROP TABLE x", "schema.table", ""])
def test_validate_table_name_rejects_unsafe_values(table_name: str) -> None:
    with pytest.raises(ValueError, match="table_name"):
        validate_table_name(table_name)


def test_validate_table_name_accepts_identifier() -> None:
    assert validate_table_name("eda_default_rate_by_age") == "eda_default_rate_by_age"


def test_write_dataframe_rejects_unsupported_mode() -> None:
    with pytest.raises(ValueError, match="mode"):
        write_dataframe(
            object(),  # type: ignore[arg-type]
            "eda_column_profile",
            "error",
            _mysql_config(),
        )


@pytest.mark.parametrize("table_name", ["eda; DROP TABLE x", "schema.table", ""])
def test_jdbc_read_and_write_reject_unsafe_table_names(
    spark: SparkSession, table_name: str
) -> None:
    empty: DataFrame = spark.createDataFrame([], "value int")
    with pytest.raises(ValueError, match="table_name"):
        write_dataframe(empty, table_name, "overwrite", _mysql_config())
    with pytest.raises(ValueError, match="table_name"):
        read_table(spark, table_name, _mysql_config())


def _extract_table_ddl(schema_sql: str, table_name: str) -> str:
    match = re.search(
        rf"CREATE TABLE IF NOT EXISTS\s+{re.escape(table_name)}\s*\((.*?)\);",
        schema_sql,
        flags=re.DOTALL,
    )
    assert match is not None, f"missing DDL for {table_name}"
    return match.group(1)


def test_stream_prediction_tables_follow_contract_and_business_key() -> None:
    schema_sql = (Path(__file__).resolve().parents[1] / "sql" / "schema.sql").read_text(
        encoding="utf-8"
    )
    predictions_ddl = _extract_table_ddl(schema_sql, "stream_predictions")
    stage_ddl = _extract_table_ddl(schema_sql, "stream_predictions_stage")

    for column in PREDICTION_MESSAGE_COLUMNS:
        assert re.search(rf"`?{re.escape(column)}`?\s+", predictions_ddl)
        assert re.search(rf"`?{re.escape(column)}`?\s+", stage_ddl)
    for time_column in ("event_time", "ingest_time", "prediction_time"):
        assert re.search(
            rf"{time_column}\s+VARCHAR\(40\)\s+NOT NULL",
            predictions_ddl,
        )
        assert re.search(
            rf"{time_column}\s+VARCHAR\(40\)\s+NOT NULL",
            stage_ddl,
        )
    assert re.search(
        r"PRIMARY KEY\s*\(\s*application_id\s*,\s*model_version\s*\)",
        predictions_ddl,
    )
    assert "PRIMARY KEY" not in stage_ddl.upper()
    assert "UNIQUE" not in stage_ddl.upper()


@pytest.mark.parametrize("case", ["missing", "extra", "reordered"])
def test_write_stream_predictions_rejects_non_contract_columns(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    base = spark.createDataFrame([], PREDICTION_MESSAGE_SCHEMA)
    if case == "missing":
        frame = base.drop("model_version")
    elif case == "extra":
        frame = base.withColumn("_debug", F.lit("must-not-store"))
    else:
        frame = base.select("risk_band", *PREDICTION_MESSAGE_COLUMNS[:-1])

    def fail_write(*args: object, **kwargs: object) -> None:
        raise AssertionError("invalid prediction schema must not reach JDBC")

    monkeypatch.setattr(mysql_io, "write_dataframe", fail_write)
    with pytest.raises(ValueError, match="PREDICTION_MESSAGE"):
        mysql_io.write_stream_predictions(frame, _mysql_config())


def _prediction_row(
    application_id: str,
    model_version: str,
    *,
    event_time: str,
    ingest_time: str,
    prediction_time: str,
    probability: float,
) -> tuple[object, ...]:
    return (
        PREDICTION_MESSAGE_SCHEMA_VERSION,
        application_id,
        event_time,
        ingest_time,
        prediction_time,
        probability,
        int(probability >= 0.67),
        "HIGH" if probability >= 0.67 else "MEDIUM",
        model_version,
    )


def test_write_stream_predictions_deduplicates_before_stage_and_merges_once(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rows = [
        _prediction_row(
            "app-a",
            "v1",
            event_time="2026-12-15T10:00:00.000+08:00",
            ingest_time="2026-12-15T10:02:00.000+08:00",
            prediction_time="2026-12-15T10:05:00.000+08:00",
            probability=0.61,
        ),
        _prediction_row(
            "app-a",
            "v1",
            event_time="2026-12-15T10:00:00.000+08:00",
            ingest_time="2026-12-15T10:01:00.000+08:00",
            prediction_time="2026-12-15T10:05:00.000+08:00",
            probability=0.62,
        ),
        _prediction_row(
            "app-a",
            "v1",
            event_time="2026-12-15T10:01:00.000+08:00",
            ingest_time="2026-12-15T10:00:00.000+08:00",
            prediction_time="2026-12-15T10:00:00.000+08:00",
            probability=0.63,
        ),
        _prediction_row(
            "app-a",
            "v2",
            event_time="2026-12-15T10:01:00.000+08:00",
            ingest_time="2026-12-15T10:02:00.000+08:00",
            prediction_time="2026-12-15T10:03:00.000+08:00",
            probability=0.64,
        ),
        _prediction_row(
            "app-b",
            "v1",
            event_time="2026-12-15T10:02:00.000+08:00",
            ingest_time="2026-12-15T10:03:00.000+08:00",
            prediction_time="2026-12-15T10:04:00.000+08:00",
            probability=0.65,
        ),
        _prediction_row(
            "app-c",
            "v1",
            event_time="2026-12-15T10:00:00.000+08:00",
            ingest_time="2026-12-15T10:01:00.000+08:00",
            prediction_time="2026-12-15T10:03:00.000+08:00",
            probability=0.66,
        ),
        _prediction_row(
            "app-c",
            "v1",
            event_time="2026-12-15T10:00:00.000+08:00",
            ingest_time="2026-12-15T10:01:00.000+08:00",
            prediction_time="2026-12-15T10:02:00.000+08:00",
            probability=0.67,
        ),
    ]
    frame = spark.createDataFrame(rows, schema=PREDICTION_MESSAGE_SCHEMA)
    config = _mysql_config(password="secret")
    calls: list[str] = []
    captured: dict[str, object] = {}

    def fake_write(
        df: DataFrame,
        table_name: str,
        mode: str,
        actual_config: MySQLConfig,
    ) -> None:
        calls.append("stage")
        captured["columns"] = df.columns
        captured["rows"] = df.orderBy("application_id", "model_version").collect()
        captured["table_name"] = table_name
        captured["mode"] = mode
        captured["config"] = actual_config

    def fake_execute(actual_spark: SparkSession, actual_config: MySQLConfig) -> int:
        calls.append("merge")
        captured["execute_spark"] = actual_spark
        captured["execute_config"] = actual_config
        return 2

    monkeypatch.setattr(mysql_io, "write_dataframe", fake_write)
    monkeypatch.setattr(mysql_io, "_execute_insert_ignore", fake_execute)

    inserted = mysql_io.write_stream_predictions(frame, config)

    assert inserted == 2
    assert calls == ["stage", "merge"]
    assert captured["columns"] == list(PREDICTION_MESSAGE_COLUMNS)
    assert captured["table_name"] == "stream_predictions_stage"
    assert captured["mode"] == "overwrite"
    assert captured["config"] is config
    assert captured["execute_spark"] is frame.sparkSession
    assert captured["execute_config"] is config
    stage_rows = captured["rows"]
    assert isinstance(stage_rows, list)
    selected = {(row.application_id, row.model_version): row for row in stage_rows}
    assert set(selected) == {
        ("app-a", "v1"),
        ("app-a", "v2"),
        ("app-b", "v1"),
        ("app-c", "v1"),
    }
    assert selected[("app-a", "v1")].probability_default == pytest.approx(0.62)
    assert selected[("app-a", "v2")].probability_default == pytest.approx(0.64)
    assert selected[("app-b", "v1")].probability_default == pytest.approx(0.65)
    assert selected[("app-c", "v1")].probability_default == pytest.approx(0.67)


def test_stream_prediction_merge_sql_is_insert_ignore_over_contract_columns() -> None:
    sql = mysql_io._STREAM_PREDICTION_INSERT_SQL

    assert sql.startswith("INSERT IGNORE INTO stream_predictions")
    assert "FROM stream_predictions_stage" in sql
    for column in PREDICTION_MESSAGE_COLUMNS:
        assert sql.count(column) >= 2


def test_execute_insert_ignore_uses_jdbc_driver_and_returns_update_count(
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = _mysql_config(password="secret")
    calls: dict[str, object] = {}

    class FakeStatement:
        def executeUpdate(self, sql: str) -> int:
            calls["sql"] = sql
            return 7

        def close(self) -> None:
            calls["statement_closed"] = True

    class FakeConnection:
        def createStatement(self) -> FakeStatement:
            return FakeStatement()

        def close(self) -> None:
            calls["connection_closed"] = True

    class FakeDriverManager:
        @staticmethod
        def getConnection(url: str, user: str, password: str) -> FakeConnection:
            calls["connection"] = (url, user, password)
            return FakeConnection()

    class FakeClass:
        @staticmethod
        def forName(name: str) -> None:
            calls["driver"] = name

    fake_jvm = SimpleNamespace(
        java=SimpleNamespace(
            lang=SimpleNamespace(Class=FakeClass),
            sql=SimpleNamespace(DriverManager=FakeDriverManager()),
        )
    )
    fake_spark = SimpleNamespace(sparkContext=SimpleNamespace(_jvm=fake_jvm))

    result = mysql_io._execute_insert_ignore(fake_spark, config)  # type: ignore[arg-type]

    assert result == 7
    assert calls["driver"] == mysql_io.JDBC_DRIVER
    assert calls["connection"] == (jdbc_url(config), "credit_user", "secret")
    assert "secret" not in str(calls["connection"][0])
    assert calls["sql"] == mysql_io._STREAM_PREDICTION_INSERT_SQL
    assert calls["statement_closed"] is True
    assert calls["connection_closed"] is True
    assert "secret" not in capsys.readouterr().out


_WINDOW_METRIC_SCHEMA = (
    "window_start string, window_end string, model_version string, "
    "event_count bigint, default_count bigint, avg_probability_default double, "
    "low_risk_count bigint, medium_risk_count bigint, high_risk_count bigint"
)
_WINDOW_METRIC_ROWS = [
    (
        "2026-12-15T10:00:00.000+08:00",
        "2026-12-15T10:00:10.000+08:00",
        "v1",
        4,
        1,
        0.475,
        2,
        1,
        1,
    ),
    (
        "2026-12-15T10:00:00.000+08:00",
        "2026-12-15T10:00:10.000+08:00",
        "v2",
        1,
        1,
        0.6,
        0,
        1,
        0,
    ),
]


def _window_metric_frame(
    spark: SparkSession,
    rows: list[tuple[object, ...]] | None = None,
) -> DataFrame:
    values = _WINDOW_METRIC_ROWS if rows is None else rows
    return spark.createDataFrame(values, schema=_WINDOW_METRIC_SCHEMA)


@pytest.mark.parametrize("case", ["missing", "extra", "reordered"])
def test_write_stream_window_metrics_rejects_non_contract_columns(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    base = _window_metric_frame(spark)
    if case == "missing":
        frame = base.drop("high_risk_count")
    elif case == "extra":
        frame = base.withColumn("_debug", F.lit("must-not-store"))
    else:
        frame = base.select(
            "window_end",
            "window_start",
            *[
                column
                for column in WINDOW_METRIC_COLUMNS
                if column not in {"window_start", "window_end"}
            ],
        )

    def fail_write(*args: object, **kwargs: object) -> None:
        raise AssertionError("invalid window schema must not reach staging")

    def fail_merge(*args: object, **kwargs: object) -> int:
        raise AssertionError("invalid window schema must not reach the merge")

    monkeypatch.setattr(mysql_io, "write_dataframe", fail_write)
    monkeypatch.setattr(
        mysql_io,
        "_execute_window_insert_ignore",
        fail_merge,
        raising=False,
    )

    with pytest.raises(ValueError, match="WINDOW_METRIC_COLUMNS"):
        mysql_io.write_stream_window_metrics(frame, _mysql_config())


def test_write_stream_window_metrics_empty_batch_skips_staging_and_merge(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    frame = _window_metric_frame(spark, [])

    def fail_write(*args: object, **kwargs: object) -> None:
        raise AssertionError("empty window batch must not overwrite staging")

    def fail_merge(*args: object, **kwargs: object) -> int:
        raise AssertionError("empty window batch must not execute the merge")

    monkeypatch.setattr(mysql_io, "write_dataframe", fail_write)
    monkeypatch.setattr(
        mysql_io,
        "_execute_window_insert_ignore",
        fail_merge,
        raising=False,
    )

    assert mysql_io.write_stream_window_metrics(frame, _mysql_config()) == 0


def test_write_stream_window_metrics_overwrites_stage_and_returns_new_count(
    spark: SparkSession,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    frame = _window_metric_frame(spark)
    config = _mysql_config(password="secret")
    calls: list[str] = []
    captured: dict[str, object] = {}

    def fake_write(
        df: DataFrame,
        table_name: str,
        mode: str,
        actual_config: MySQLConfig,
    ) -> None:
        calls.append("stage")
        captured["df"] = df
        captured["columns"] = df.columns
        captured["rows"] = df.orderBy("model_version").collect()
        captured["table_name"] = table_name
        captured["mode"] = mode
        captured["config"] = actual_config

    def fake_merge(actual_spark: SparkSession, actual_config: MySQLConfig) -> int:
        calls.append("merge")
        captured["execute_spark"] = actual_spark
        captured["execute_config"] = actual_config
        return 1

    monkeypatch.setattr(mysql_io, "write_dataframe", fake_write)
    monkeypatch.setattr(
        mysql_io,
        "_execute_window_insert_ignore",
        fake_merge,
        raising=False,
    )

    inserted = mysql_io.write_stream_window_metrics(frame, config)

    assert inserted == 1
    assert calls == ["stage", "merge"]
    assert captured["df"] is frame
    assert captured["columns"] == list(WINDOW_METRIC_COLUMNS)
    assert captured["table_name"] == "stream_window_metrics_stage"
    assert captured["mode"] == "overwrite"
    assert captured["config"] is config
    assert captured["execute_spark"] is frame.sparkSession
    assert captured["execute_config"] is config
    rows = captured["rows"]
    assert isinstance(rows, list)
    assert [row.model_version for row in rows] == ["v1", "v2"]
    assert rows[0].event_count == 4
    assert rows[0].avg_probability_default == pytest.approx(0.475)
    assert rows[1].high_risk_count == 0


def test_stream_window_metrics_merge_sql_is_insert_ignore_over_contract_columns() -> None:
    sql = mysql_io._STREAM_WINDOW_METRICS_INSERT_SQL

    assert sql.startswith("INSERT IGNORE INTO stream_window_metrics")
    assert "FROM stream_window_metrics_stage" in sql
    for column in WINDOW_METRIC_COLUMNS:
        assert sql.count(column) >= 2


def test_execute_window_insert_ignore_uses_jdbc_driver_and_returns_update_count(
    capsys: pytest.CaptureFixture[str],
) -> None:
    config = _mysql_config(password="secret")
    calls: dict[str, object] = {}

    class FakeStatement:
        def executeUpdate(self, sql: str) -> int:
            calls["sql"] = sql
            return 3

        def close(self) -> None:
            calls["statement_closed"] = True

    class FakeConnection:
        def createStatement(self) -> FakeStatement:
            return FakeStatement()

        def close(self) -> None:
            calls["connection_closed"] = True

    class FakeDriverManager:
        @staticmethod
        def getConnection(url: str, user: str, password: str) -> FakeConnection:
            calls["connection"] = (url, user, password)
            return FakeConnection()

    class FakeClass:
        @staticmethod
        def forName(name: str) -> None:
            calls["driver"] = name

    fake_jvm = SimpleNamespace(
        java=SimpleNamespace(
            lang=SimpleNamespace(Class=FakeClass),
            sql=SimpleNamespace(DriverManager=FakeDriverManager()),
        )
    )
    fake_spark = SimpleNamespace(sparkContext=SimpleNamespace(_jvm=fake_jvm))

    result = mysql_io._execute_window_insert_ignore(  # type: ignore[attr-defined]
        fake_spark,  # type: ignore[arg-type]
        config,
    )

    assert result == 3
    assert calls["driver"] == mysql_io.JDBC_DRIVER
    assert calls["connection"] == (jdbc_url(config), "credit_user", "secret")
    assert calls["sql"] == mysql_io._STREAM_WINDOW_METRICS_INSERT_SQL
    assert calls["statement_closed"] is True
    assert calls["connection_closed"] is True
    assert "secret" not in capsys.readouterr().out
