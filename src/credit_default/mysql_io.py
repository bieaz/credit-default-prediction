"""Safe Spark JDBC helpers for EDA, model, and streaming prediction tables."""

from __future__ import annotations

import re

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from credit_default.config import MySQLConfig
from credit_default.schemas import PREDICTION_MESSAGE_COLUMNS, WINDOW_METRIC_COLUMNS

JDBC_DRIVER = "com.mysql.cj.jdbc.Driver"
TABLE_NAME_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
STREAM_PREDICTIONS_TABLE = "stream_predictions"
STREAM_PREDICTIONS_STAGE_TABLE = "stream_predictions_stage"
STREAM_WINDOW_METRICS_TABLE = "stream_window_metrics"
STREAM_WINDOW_METRICS_STAGE_TABLE = "stream_window_metrics_stage"
_JDBC_URL_SUFFIX = (
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=Asia%2FShanghai"
)
_STREAM_PREDICTION_INSERT_SQL = (
    f"INSERT IGNORE INTO {STREAM_PREDICTIONS_TABLE} ("
    + ", ".join(PREDICTION_MESSAGE_COLUMNS)
    + ") SELECT "
    + ", ".join(PREDICTION_MESSAGE_COLUMNS)
    + f" FROM {STREAM_PREDICTIONS_STAGE_TABLE}"
)
_STREAM_WINDOW_METRICS_INSERT_SQL = (
    f"INSERT IGNORE INTO {STREAM_WINDOW_METRICS_TABLE} ("
    + ", ".join(WINDOW_METRIC_COLUMNS)
    + ") SELECT "
    + ", ".join(WINDOW_METRIC_COLUMNS)
    + f" FROM {STREAM_WINDOW_METRICS_STAGE_TABLE}"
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


def _execute_insert_ignore_sql(
    spark: SparkSession,
    config: MySQLConfig,
    sql: str,
) -> int:
    """Execute a staging-table merge through the MySQL JDBC driver."""
    jvm = spark.sparkContext._jvm
    if jvm is None:
        raise RuntimeError("Spark JVM is unavailable for MySQL JDBC merge")
    jvm.java.lang.Class.forName(JDBC_DRIVER)
    connection = jvm.java.sql.DriverManager.getConnection(
        jdbc_url(config),
        config.user,
        config.password,
    )
    try:
        statement = connection.createStatement()
        try:
            return int(statement.executeUpdate(sql))
        finally:
            statement.close()
    finally:
        connection.close()


def _execute_insert_ignore(spark: SparkSession, config: MySQLConfig) -> int:
    """Merge the prediction staging table through the MySQL JDBC driver."""
    return _execute_insert_ignore_sql(
        spark,
        config,
        _STREAM_PREDICTION_INSERT_SQL,
    )


def _execute_window_insert_ignore(
    spark: SparkSession,
    config: MySQLConfig,
) -> int:
    """Merge the window staging table through the MySQL JDBC driver."""
    return _execute_insert_ignore_sql(
        spark,
        config,
        _STREAM_WINDOW_METRICS_INSERT_SQL,
    )


def _deduplicate_stream_predictions(batch_df: DataFrame) -> DataFrame:
    dedupe_window = Window.partitionBy("application_id", "model_version").orderBy(
        F.col("event_time").asc_nulls_last(),
        F.col("ingest_time").asc_nulls_last(),
        F.col("prediction_time").asc_nulls_last(),
    )
    return (
        batch_df.select(*PREDICTION_MESSAGE_COLUMNS)
        .withColumn("_stream_prediction_rank", F.row_number().over(dedupe_window))
        .filter(F.col("_stream_prediction_rank") == 1)
        .drop("_stream_prediction_rank")
    )


def write_stream_predictions(batch_df: DataFrame, config: MySQLConfig) -> int:
    """Write one microbatch idempotently and return the number of newly inserted rows.

    The staging table is overwritten with the deterministically deduplicated batch,
    then INSERT IGNORE preserves any row already committed for the same
    (application_id, model_version) business key.
    """
    if batch_df.columns != list(PREDICTION_MESSAGE_COLUMNS):
        raise ValueError(
            "stream prediction batch must exactly match PREDICTION_MESSAGE_COLUMNS"
        )
    deduplicated = _deduplicate_stream_predictions(batch_df)
    write_dataframe(
        deduplicated,
        STREAM_PREDICTIONS_STAGE_TABLE,
        "overwrite",
        config,
    )
    return _execute_insert_ignore(batch_df.sparkSession, config)


def write_stream_window_metrics(batch_df: DataFrame, config: MySQLConfig) -> int:
    """Idempotently write completed window metrics and return newly inserted rows.

    An empty microbatch returns zero without touching the staging table. A
    non-empty batch overwrites the single-writer staging table and then merges
    through ``INSERT IGNORE`` so batch retries and replay do not duplicate rows.
    """
    if batch_df.columns != list(WINDOW_METRIC_COLUMNS):
        raise ValueError(
            "window batch must exactly match WINDOW_METRIC_COLUMNS"
        )
    if batch_df.limit(1).count() == 0:
        return 0
    write_dataframe(
        batch_df,
        STREAM_WINDOW_METRICS_STAGE_TABLE,
        "overwrite",
        config,
    )
    return _execute_window_insert_ignore(batch_df.sparkSession, config)
