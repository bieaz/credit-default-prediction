"""Read-only MySQL queries backing the S7 Dashboard."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import pymysql

from credit_default.config import MySQLConfig

_PREDICTION_SUMMARY_SQL = """
SELECT
    COUNT(*) AS prediction_count,
    AVG(probability_default) AS avg_probability_default,
    MAX(prediction_time) AS latest_prediction_time,
    SUM(CASE WHEN risk_band = 'LOW' THEN 1 ELSE 0 END) AS low_risk_count,
    SUM(CASE WHEN risk_band = 'MEDIUM' THEN 1 ELSE 0 END) AS medium_risk_count,
    SUM(CASE WHEN risk_band = 'HIGH' THEN 1 ELSE 0 END) AS high_risk_count
FROM stream_predictions
WHERE model_version = %s
"""

_WINDOW_SUMMARY_SQL = """
SELECT
    COUNT(*) AS completed_window_count,
    MAX(window_end) AS latest_window_end
FROM stream_window_metrics
WHERE model_version = %s
"""

_RECENT_WINDOWS_SQL = """
SELECT
    window_start,
    window_end,
    model_version,
    event_count,
    default_count,
    avg_probability_default,
    low_risk_count,
    medium_risk_count,
    high_risk_count
FROM stream_window_metrics
WHERE model_version = %s
ORDER BY window_end DESC, window_start DESC
LIMIT %s
"""

_RECENT_PREDICTIONS_SQL = """
SELECT
    schema_version,
    application_id,
    event_time,
    ingest_time,
    prediction_time,
    probability_default,
    prediction,
    risk_band,
    model_version
FROM stream_predictions
WHERE model_version = %s
ORDER BY prediction_time DESC, application_id DESC
LIMIT %s
"""

_PROBE_PREDICTIONS_SQL = "SELECT 1 FROM stream_predictions LIMIT 1"
_PROBE_WINDOWS_SQL = "SELECT 1 FROM stream_window_metrics LIMIT 1"
_RISK_BANDS = ("LOW", "MEDIUM", "HIGH")
_CST = timezone(timedelta(hours=8))


class DashboardDatabaseError(RuntimeError):
    """Raised when the Dashboard cannot safely read MySQL."""


def _connect(config: MySQLConfig):
    return pymysql.connect(
        host=config.host,
        port=config.port,
        database=config.database,
        user=config.user,
        password=config.password,
        autocommit=False,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        read_timeout=5,
        write_timeout=5,
        charset="utf8mb4",
    )


def _database_unavailable() -> DashboardDatabaseError:
    return DashboardDatabaseError("database unavailable")


def _validate_model_version(value: object) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or "\x00" in value
    ):
        raise ValueError("model_version must be a non-empty string")
    return value


def _validate_limit(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= 100:
        raise ValueError(f"{field_name} must be an integer between 1 and 100")
    return value


def _as_float(value: object) -> float | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    return float(value)


def _as_int(value: object) -> int:
    if value is None:
        return 0
    return int(value)


def _window_row(row: dict[str, Any]) -> dict[str, object]:
    return {
        "window_start": row.get("window_start"),
        "window_end": row.get("window_end"),
        "model_version": row.get("model_version"),
        "event_count": _as_int(row.get("event_count")),
        "default_count": _as_int(row.get("default_count")),
        "avg_probability_default": _as_float(row.get("avg_probability_default")),
        "low_risk_count": _as_int(row.get("low_risk_count")),
        "medium_risk_count": _as_int(row.get("medium_risk_count")),
        "high_risk_count": _as_int(row.get("high_risk_count")),
    }


def _prediction_row(row: dict[str, Any]) -> dict[str, object]:
    return {
        "schema_version": row.get("schema_version"),
        "application_id": row.get("application_id"),
        "event_time": row.get("event_time"),
        "ingest_time": row.get("ingest_time"),
        "prediction_time": row.get("prediction_time"),
        "probability_default": _as_float(row.get("probability_default")),
        "prediction": _as_int(row.get("prediction")),
        "risk_band": row.get("risk_band"),
        "model_version": row.get("model_version"),
    }


def check_database(config: MySQLConfig) -> None:
    """Verify connectivity and that both read-only source tables exist."""
    connection = None
    try:
        connection = _connect(config)
        with connection.cursor() as cursor:
            cursor.execute(_PROBE_PREDICTIONS_SQL)
            cursor.execute(_PROBE_WINDOWS_SQL)
    except Exception:
        raise _database_unavailable() from None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass


def fetch_dashboard_snapshot(
    config: MySQLConfig,
    *,
    model_version: str,
    prediction_limit: int,
    window_limit: int,
) -> dict[str, object]:
    """Return the fixed Dashboard snapshot using short-lived read-only queries."""
    validated_model_version = _validate_model_version(model_version)
    validated_prediction_limit = _validate_limit(
        prediction_limit,
        "prediction_limit",
    )
    validated_window_limit = _validate_limit(window_limit, "window_limit")

    connection = None
    try:
        connection = _connect(config)
        with connection.cursor() as cursor:
            cursor.execute(_PREDICTION_SUMMARY_SQL, (validated_model_version,))
            prediction_summary = cursor.fetchone() or {}

            cursor.execute(_WINDOW_SUMMARY_SQL, (validated_model_version,))
            window_summary = cursor.fetchone() or {}

            cursor.execute(
                _RECENT_WINDOWS_SQL,
                (validated_model_version, validated_window_limit),
            )
            window_rows_desc = cursor.fetchall() or []

            cursor.execute(
                _RECENT_PREDICTIONS_SQL,
                (validated_model_version, validated_prediction_limit),
            )
            prediction_rows = cursor.fetchall() or []
    except Exception:
        raise _database_unavailable() from None
    finally:
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass

    windows = [_window_row(row) for row in reversed(window_rows_desc)]
    recent_predictions = [_prediction_row(row) for row in prediction_rows]
    risk_distribution = {
        band: _as_int(prediction_summary.get(f"{band.lower()}_risk_count"))
        for band in _RISK_BANDS
    }
    generated_at = datetime.now(_CST).isoformat(timespec="milliseconds")

    return {
        "model_version": validated_model_version,
        "generated_at": generated_at,
        "summary": {
            "prediction_count": _as_int(
                prediction_summary.get("prediction_count")
            ),
            "avg_probability_default": _as_float(
                prediction_summary.get("avg_probability_default")
            ),
            "completed_window_count": _as_int(
                window_summary.get("completed_window_count")
            ),
            "latest_prediction_time": prediction_summary.get(
                "latest_prediction_time"
            ),
            "latest_window_end": window_summary.get("latest_window_end"),
        },
        "risk_distribution": risk_distribution,
        "windows": windows,
        "latest_window": windows[-1] if windows else None,
        "recent_predictions": recent_predictions,
    }
