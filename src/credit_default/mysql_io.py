"""Safe Spark JDBC helpers for the five S2 EDA tables."""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession

from credit_default.config import MySQLConfig

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_JDBC_URL_SUFFIX = (
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia%2FShanghai"
)


def validate_table_name(table_name: str) -> str:
    """Accept only simple MySQL identifiers used by this project."""
    if not TABLE_NAME_PATTERN.fullmatch(table_name):
        raise ValueError(f"unsafe table_name: {table_name!r}")
    return table_name


def jdbc_url(config: MySQLConfig) -> str:
    return (
        f"jdbc:mysql://{config.host}:{config.port}/{config.database}"
        f"{_JDBC_URL_SUFFIX}"
    )


def jdbc_options(config: MySQLConfig) -> dict[str, str]:
    return {
        "url": jdbc_url(config),
        "user": config.user,
        "password": config.password,
        "driver": JDBC_DRIVER,
    }


def write_dataframe(
    df: DataFrame,
    table_name: str,
    mode: str,
    config: MySQLConfig,
) -> None:
    """Write a DataFrame with overwrite/append while hiding credentials."""
    table_name = validate_table_name(table_name)
    if mode not in {"overwrite", "append"}:
        raise ValueError(f"unsupported mode: {mode!r}")

    writer = df.write.format("jdbc").options(**jdbc_options(config))
    if mode == "overwrite":
        writer = writer.option("truncate", "true")
    writer.option("dbtable", table_name).mode(mode).save()


def read_table(
    spark: SparkSession,
    table_name: str,
    config: MySQLConfig,
) -> DataFrame:
    """Read a validated table through the same JDBC configuration."""
    table_name = validate_table_name(table_name)
    return (
        spark.read.format("jdbc")
        .options(**jdbc_options(config))
        .option("dbtable", table_name)
        .load()
    )
