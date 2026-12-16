"""Unit tests for the read-only S7 Dashboard query layer."""

from __future__ import annotations

import ast
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

from credit_default.config import MySQLConfig

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODEL_VERSION = "s3-v1"
MYSQL_CONFIG = MySQLConfig(
    host="db.example.test",
    port=3306,
    database="credit_default",
    user="dashboard_reader",
    password="super-secret-password",
)


class _FakeCursor:
    def __init__(self, responder, calls: list[tuple[str, Any]]) -> None:
        self._responder = responder
        self._calls = calls
        self._one: Any = None
        self._many: list[Any] = []

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, traceback):
        return False

    def execute(self, sql: str, params: Any = None) -> None:
        self._calls.append((sql, params))
        response = self._responder(sql, params)
        if isinstance(response, dict):
            self._one = response
            self._many = []
        else:
            self._one = None
            self._many = list(response or [])

    def fetchone(self):
        return self._one

    def fetchall(self):
        return self._many


class _FakeConnection:
    def __init__(self, responder) -> None:
        self._responder = responder
        self.calls: list[tuple[str, Any]] = []
        self.closed = False

    def cursor(self):
        return _FakeCursor(self._responder, self.calls)

    def close(self) -> None:
        self.closed = True


def _compact(sql: str) -> str:
    return " ".join(sql.split())


def _install_connection(monkeypatch, responder):
    connection = _FakeConnection(responder)
    connect_calls: list[dict[str, Any]] = []

    def fake_connect(**kwargs):
        connect_calls.append(kwargs)
        return connection

    monkeypatch.setattr("dashboard.queries.pymysql.connect", fake_connect)
    return connection, connect_calls


def _contract_responder(sql: str, params: Any):
    compact = _compact(sql)
    if "AS prediction_count" in compact:
        return {
            "prediction_count": 3,
            "avg_probability_default": Decimal("0.35"),
            "latest_prediction_time": "2026-12-16T10:00:03.000+08:00",
            "low_risk_count": 1,
            "medium_risk_count": 1,
            "high_risk_count": 1,
        }
    if "AS completed_window_count" in compact:
        return {
            "completed_window_count": 2,
            "latest_window_end": "2026-12-16T10:00:20.000+08:00",
        }
    if "ORDER BY window_end DESC" in compact:
        return [
            {
                "window_start": "2026-12-16T10:00:10.000+08:00",
                "window_end": "2026-12-16T10:00:20.000+08:00",
                "model_version": MODEL_VERSION,
                "event_count": 2,
                "default_count": 1,
                "avg_probability_default": Decimal("0.60"),
                "low_risk_count": 0,
                "medium_risk_count": 1,
                "high_risk_count": 1,
            },
            {
                "window_start": "2026-12-16T10:00:00.000+08:00",
                "window_end": "2026-12-16T10:00:10.000+08:00",
                "model_version": MODEL_VERSION,
                "event_count": 1,
                "default_count": 0,
                "avg_probability_default": 0.10,
                "low_risk_count": 1,
                "medium_risk_count": 0,
                "high_risk_count": 0,
            },
        ]
    if "ORDER BY prediction_time DESC" in compact:
        return [
            {
                "schema_version": "s4-v1",
                "application_id": "app-003",
                "event_time": "2026-12-16T10:00:03.000+08:00",
                "ingest_time": "2026-12-16T10:00:03.100+08:00",
                "prediction_time": "2026-12-16T10:00:03.200+08:00",
                "probability_default": Decimal("0.80"),
                "prediction": 1,
                "risk_band": "HIGH",
                "model_version": MODEL_VERSION,
            },
            {
                "schema_version": "s4-v1",
                "application_id": "app-002",
                "event_time": "2026-12-16T10:00:02.000+08:00",
                "ingest_time": "2026-12-16T10:00:02.100+08:00",
                "prediction_time": "2026-12-16T10:00:02.200+08:00",
                "probability_default": 0.15,
                "prediction": 0,
                "risk_band": "LOW",
                "model_version": MODEL_VERSION,
            },
        ]
    raise AssertionError(f"unexpected Dashboard query: {sql}")


def test_fetch_dashboard_snapshot_returns_current_model_contract(monkeypatch):
    from dashboard.queries import DashboardDatabaseError, fetch_dashboard_snapshot

    connection, connect_calls = _install_connection(monkeypatch, _contract_responder)

    snapshot = fetch_dashboard_snapshot(
        MYSQL_CONFIG,
        model_version=MODEL_VERSION,
        prediction_limit=2,
        window_limit=3,
    )

    assert isinstance(snapshot, dict)
    assert set(snapshot) == {
        "model_version",
        "generated_at",
        "summary",
        "risk_distribution",
        "windows",
        "latest_window",
        "recent_predictions",
    }
    assert snapshot["model_version"] == MODEL_VERSION
    generated_at = datetime.fromisoformat(snapshot["generated_at"])
    assert generated_at.utcoffset() == timedelta(hours=8)
    assert snapshot["generated_at"].endswith("+08:00")
    assert snapshot["summary"] == {
        "prediction_count": 3,
        "avg_probability_default": pytest.approx(0.35),
        "completed_window_count": 2,
        "latest_prediction_time": "2026-12-16T10:00:03.000+08:00",
        "latest_window_end": "2026-12-16T10:00:20.000+08:00",
    }
    assert snapshot["risk_distribution"] == {"LOW": 1, "MEDIUM": 1, "HIGH": 1}
    assert [row["window_end"] for row in snapshot["windows"]] == [
        "2026-12-16T10:00:10.000+08:00",
        "2026-12-16T10:00:20.000+08:00",
    ]
    assert snapshot["latest_window"] == snapshot["windows"][-1]
    assert snapshot["latest_window"]["avg_probability_default"] == pytest.approx(0.60)
    assert snapshot["latest_window"]["event_count"] == 2
    assert snapshot["recent_predictions"][0]["application_id"] == "app-003"
    assert snapshot["recent_predictions"][0]["probability_default"] == pytest.approx(0.80)
    assert snapshot["recent_predictions"][1]["application_id"] == "app-002"
    assert snapshot["recent_predictions"][1]["probability_default"] == pytest.approx(0.15)

    assert len(connect_calls) == 1
    connect_kwargs = connect_calls[0]
    assert connect_kwargs["host"] == MYSQL_CONFIG.host
    assert connect_kwargs["port"] == MYSQL_CONFIG.port
    assert connect_kwargs["database"] == MYSQL_CONFIG.database
    assert connect_kwargs["user"] == MYSQL_CONFIG.user
    assert connect_kwargs["password"] == MYSQL_CONFIG.password
    assert connect_kwargs["autocommit"] is False
    assert connection.closed is True

    assert len(connection.calls) == 4
    for sql, params in connection.calls:
        compact = _compact(sql)
        assert compact.split()[0].upper() == "SELECT"
        assert "stream_predictions_stage" not in compact
        assert "stream_window_metrics_stage" not in compact
        assert any(
            banned in compact.upper()
            for banned in (" INSERT ", " UPDATE ", " DELETE ", " REPLACE ", " DROP ", " ALTER ", " TRUNCATE ")
        ) is False
        assert params[0] == MODEL_VERSION

    sql_by_fragment = {
        _compact(sql): params for sql, params in connection.calls
    }
    prediction_summary = next(
        (sql, params)
        for sql, params in sql_by_fragment.items()
        if "AS prediction_count" in sql
    )
    assert prediction_summary[1] == (MODEL_VERSION,)
    window_summary = next(
        (sql, params)
        for sql, params in sql_by_fragment.items()
        if "AS completed_window_count" in sql
    )
    assert window_summary[1] == (MODEL_VERSION,)
    windows_query = next(
        (sql, params)
        for sql, params in sql_by_fragment.items()
        if "ORDER BY window_end DESC, window_start DESC" in sql
    )
    assert windows_query[1] == (MODEL_VERSION, 3)
    predictions_query = next(
        (sql, params)
        for sql, params in sql_by_fragment.items()
        if "ORDER BY prediction_time DESC, application_id DESC" in sql
    )
    assert predictions_query[1] == (MODEL_VERSION, 2)


def test_fetch_dashboard_snapshot_handles_empty_database(monkeypatch):
    from dashboard.queries import fetch_dashboard_snapshot

    def responder(sql: str, params: Any):
        compact = _compact(sql)
        if "AS prediction_count" in compact:
            return {
                "prediction_count": 0,
                "avg_probability_default": None,
                "latest_prediction_time": None,
                "low_risk_count": None,
                "medium_risk_count": None,
                "high_risk_count": None,
            }
        if "AS completed_window_count" in compact:
            return {"completed_window_count": 0, "latest_window_end": None}
        if "ORDER BY" in compact:
            return []
        raise AssertionError(f"unexpected query: {sql}")

    connection, _ = _install_connection(monkeypatch, responder)

    snapshot = fetch_dashboard_snapshot(
        MYSQL_CONFIG,
        model_version=MODEL_VERSION,
        prediction_limit=10,
        window_limit=12,
    )

    assert snapshot["summary"] == {
        "prediction_count": 0,
        "avg_probability_default": None,
        "completed_window_count": 0,
        "latest_prediction_time": None,
        "latest_window_end": None,
    }
    assert snapshot["risk_distribution"] == {"LOW": 0, "MEDIUM": 0, "HIGH": 0}
    assert snapshot["windows"] == []
    assert snapshot["latest_window"] is None
    assert snapshot["recent_predictions"] == []
    assert connection.closed is True


@pytest.mark.parametrize("failure_point", ["connect", "query"])
def test_fetch_dashboard_snapshot_error_is_sanitized(monkeypatch, failure_point):
    from dashboard.queries import DashboardDatabaseError, fetch_dashboard_snapshot

    secret_detail = (
        "SELECT password FROM x WHERE password='super-secret-password' "
        "host=db.example.test SQL syntax error"
    )
    connection = _FakeConnection(
        lambda sql, params: (_ for _ in ()).throw(RuntimeError(secret_detail))
    )

    def fake_connect(**kwargs):
        if failure_point == "connect":
            raise RuntimeError(f"mysql://reader:super-secret-password@db.example.test")
        return connection

    monkeypatch.setattr("dashboard.queries.pymysql.connect", fake_connect)

    with pytest.raises(DashboardDatabaseError) as caught:
        fetch_dashboard_snapshot(
            MYSQL_CONFIG,
            model_version=MODEL_VERSION,
            prediction_limit=10,
            window_limit=12,
        )

    message = str(caught.value)
    assert message == "database unavailable"
    assert "super-secret-password" not in message
    assert "db.example.test" not in message
    assert "SELECT" not in message
    assert caught.value.__cause__ is None
    if failure_point == "query":
        assert connection.closed is True


def test_check_database_probes_both_tables_read_only(monkeypatch):
    from dashboard.queries import check_database

    connection, connect_calls = _install_connection(
        monkeypatch,
        lambda sql, params: {},
    )

    assert check_database(MYSQL_CONFIG) is None

    assert len(connect_calls) == 1
    assert connect_calls[0]["autocommit"] is False
    assert connection.closed is True
    compact_sql = [_compact(sql) for sql, _ in connection.calls]
    assert len(compact_sql) == 2
    assert all(sql.startswith("SELECT ") for sql in compact_sql)
    assert any("FROM stream_predictions" in sql for sql in compact_sql)
    assert any("FROM stream_window_metrics" in sql for sql in compact_sql)
    assert all("_stage" not in sql for sql in compact_sql)


def test_check_database_error_is_sanitized(monkeypatch):
    from dashboard.queries import DashboardDatabaseError, check_database

    def fake_connect(**kwargs):
        raise RuntimeError(
            "connection failed password=super-secret-password host=db.example.test"
        )

    monkeypatch.setattr("dashboard.queries.pymysql.connect", fake_connect)

    with pytest.raises(DashboardDatabaseError) as caught:
        check_database(MYSQL_CONFIG)

    assert str(caught.value) == "database unavailable"
    assert "super-secret-password" not in str(caught.value)
    assert "db.example.test" not in str(caught.value)
    assert caught.value.__cause__ is None


@pytest.mark.parametrize(
    ("keyword", "value"),
    [
        ("model_version", ""),
        ("model_version", "   "),
        ("model_version", None),
        ("prediction_limit", 0),
        ("prediction_limit", 101),
        ("prediction_limit", True),
        ("prediction_limit", "10"),
        ("window_limit", 0),
        ("window_limit", 101),
        ("window_limit", True),
        ("window_limit", "12"),
    ],
)
def test_fetch_dashboard_snapshot_validates_inputs_before_connecting(
    monkeypatch,
    keyword,
    value,
):
    from dashboard.queries import fetch_dashboard_snapshot

    called = False

    def fake_connect(**kwargs):
        nonlocal called
        called = True
        raise AssertionError("connect must not be called for invalid input")

    monkeypatch.setattr("dashboard.queries.pymysql.connect", fake_connect)
    kwargs = {
        "model_version": MODEL_VERSION,
        "prediction_limit": 10,
        "window_limit": 12,
    }
    kwargs[keyword] = value

    with pytest.raises(ValueError):
        fetch_dashboard_snapshot(MYSQL_CONFIG, **kwargs)
    assert called is False


def test_queries_module_does_not_import_pyspark_or_mysql_io():
    source_path = PROJECT_ROOT / "dashboard" / "queries.py"
    tree = ast.parse(source_path.read_text(encoding="utf-8"))
    imported: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imported.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imported.append(node.module)

    assert "pymysql" in imported
    assert all(not name.startswith("pyspark") for name in imported)
    assert all(not name.startswith("credit_default.mysql_io") for name in imported)
    assert all(not name.startswith("credit_default.schemas") for name in imported)
