from __future__ import annotations

import pytest
from pyspark.sql import DataFrame, SparkSession

from credit_default.config import MySQLConfig
from credit_default.mysql_io import (
    jdbc_options,
    jdbc_url,
    read_table,
    validate_table_name,
    write_dataframe,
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
