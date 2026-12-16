"""Unit and HTTP contract tests for the S7 Flask Dashboard."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

import pytest

from credit_default.config import DashboardConfig, MySQLConfig, load_config

PROJECT_ROOT = Path(__file__).resolve().parents[1]
MODEL_VERSION = "s3-v1"
MYSQL_CONFIG = MySQLConfig(
    host="db.example.test",
    port=3306,
    database="credit_default",
    user="dashboard_reader",
    password="super-secret-password",
)


def _app_config(
    *,
    poll_interval_ms: int = 2000,
    recent_predictions_limit: int = 7,
    recent_windows_limit: int = 9,
):
    base = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={},
    )
    return replace(
        base,
        mysql=MYSQL_CONFIG,
        dashboard=replace(
            DashboardConfig(),
            poll_interval_ms=poll_interval_ms,
            recent_predictions_limit=recent_predictions_limit,
            recent_windows_limit=recent_windows_limit,
        ),
    )


def _empty_snapshot() -> dict[str, object]:
    return {
        "model_version": MODEL_VERSION,
        "generated_at": "2026-12-16T12:00:00.000+08:00",
        "summary": {
            "prediction_count": 0,
            "avg_probability_default": None,
            "completed_window_count": 0,
            "latest_prediction_time": None,
            "latest_window_end": None,
        },
        "risk_distribution": {"LOW": 0, "MEDIUM": 0, "HIGH": 0},
        "windows": [],
        "latest_window": None,
        "recent_predictions": [],
    }


def _nonempty_snapshot() -> dict[str, object]:
    latest_window = {
        "window_start": "2026-12-16T10:00:10.000+08:00",
        "window_end": "2026-12-16T10:00:20.000+08:00",
        "model_version": MODEL_VERSION,
        "event_count": 2,
        "default_count": 1,
        "avg_probability_default": 0.6,
        "low_risk_count": 0,
        "medium_risk_count": 1,
        "high_risk_count": 1,
    }
    return {
        "model_version": MODEL_VERSION,
        "generated_at": "2026-12-16T12:00:01.000+08:00",
        "summary": {
            "prediction_count": 3,
            "avg_probability_default": 0.35,
            "completed_window_count": 2,
            "latest_prediction_time": "2026-12-16T10:00:03.000+08:00",
            "latest_window_end": "2026-12-16T10:00:20.000+08:00",
        },
        "risk_distribution": {"LOW": 1, "MEDIUM": 1, "HIGH": 1},
        "windows": [
            {
                "window_start": "2026-12-16T10:00:00.000+08:00",
                "window_end": "2026-12-16T10:00:10.000+08:00",
                "model_version": MODEL_VERSION,
                "event_count": 1,
                "default_count": 0,
                "avg_probability_default": 0.1,
                "low_risk_count": 1,
                "medium_risk_count": 0,
                "high_risk_count": 0,
            },
            latest_window,
        ],
        "latest_window": latest_window,
        "recent_predictions": [
            {
                "schema_version": "s4-v1",
                "application_id": "app-003",
                "event_time": "2026-12-16T10:00:03.000+08:00",
                "ingest_time": "2026-12-16T10:00:03.100+08:00",
                "prediction_time": "2026-12-16T10:00:03.200+08:00",
                "probability_default": 0.8,
                "prediction": 1,
                "risk_band": "HIGH",
                "model_version": MODEL_VERSION,
            }
        ],
    }


def test_root_serves_offline_dashboard_and_local_assets():
    from dashboard.app import create_app

    app = create_app(_app_config(poll_interval_ms=3500))
    client = app.test_client()

    page = client.get("/")
    assert page.status_code == 200
    assert page.content_type.startswith("text/html")
    html = page.get_data(as_text=True)

    for path in (
        "/static/dashboard.css",
        "/static/vendor/echarts.min.js",
        "/static/dashboard.js",
    ):
        assert path in html
        asset = client.get(path)
        assert asset.status_code == 200
        assert asset.data

    assert 'data-poll-interval-ms="3500"' in html
    assert "cdn" not in html.lower()
    assert "https://" not in html
    assert "http://" not in html

    stylesheet = client.get("/static/dashboard.css")
    assert stylesheet.content_type.startswith("text/css")
    script = client.get("/static/dashboard.js")
    assert "javascript" in script.content_type

    for element_id in (
        "model-version",
        "last-refreshed",
        "database-status",
        "error-banner",
        "prediction-count",
        "avg-probability",
        "completed-window-count",
        "summary-latest-prediction-time",
        "summary-latest-window-end",
        "risk-chart",
        "trend-chart",
        "latest-window-empty",
        "latest-window-content",
        "predictions-empty",
        "predictions-body",
    ):
        assert f'id="{element_id}"' in html


def test_vendored_echarts_records_version_and_license():
    path = PROJECT_ROOT / "dashboard" / "static" / "vendor" / "echarts.min.js"
    assert path.is_file()
    assert path.stat().st_size > 500_000
    header = path.read_text(encoding="utf-8")[:2000]
    assert "ECharts 5.6.0" in header
    assert "Apache-2.0" in header


def test_api_dashboard_returns_empty_contract_without_caching(monkeypatch):
    from dashboard.app import create_app

    calls: list[tuple[MySQLConfig, dict[str, Any]]] = []
    snapshot = _empty_snapshot()

    def loader(config: MySQLConfig, **kwargs: Any) -> dict[str, object]:
        calls.append((config, kwargs))
        return snapshot

    app = create_app(_app_config(), snapshot_loader=loader)
    response = app.test_client().get("/api/dashboard")

    assert response.status_code == 200
    assert response.is_json
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == snapshot
    assert calls == [
        (
            MYSQL_CONFIG,
            {
                "model_version": MODEL_VERSION,
                "prediction_limit": 7,
                "window_limit": 9,
            },
        )
    ]


def test_api_dashboard_returns_latest_snapshot_contract():
    from dashboard.app import create_app

    snapshot = _nonempty_snapshot()
    app = create_app(_app_config(), snapshot_loader=lambda *args, **kwargs: snapshot)
    response = app.test_client().get("/api/dashboard")

    assert response.status_code == 200
    payload = response.get_json()
    assert payload == snapshot
    assert set(payload) == {
        "model_version",
        "generated_at",
        "summary",
        "risk_distribution",
        "windows",
        "latest_window",
        "recent_predictions",
    }
    assert payload["windows"][-1] == payload["latest_window"]


def test_api_dashboard_sanitizes_database_errors():
    from dashboard.app import create_app
    from dashboard.queries import DashboardDatabaseError

    def failing_loader(*args, **kwargs):
        raise DashboardDatabaseError(
            "password=super-secret-password host=db.example.test SQL failed"
        )

    app = create_app(_app_config(), snapshot_loader=failing_loader)
    response = app.test_client().get("/api/dashboard")

    assert response.status_code == 503
    assert response.is_json
    assert response.headers["Cache-Control"] == "no-store"
    assert response.get_json() == {"error": "database_unavailable"}
    body = response.get_data(as_text=True)
    assert "super-secret-password" not in body
    assert "db.example.test" not in body
    assert "SQL" not in body


def test_healthz_checks_both_dashboard_tables(monkeypatch):
    from dashboard.app import create_app

    called: list[MySQLConfig] = []

    def fake_check(config: MySQLConfig) -> None:
        called.append(config)

    monkeypatch.setattr("dashboard.app.check_database", fake_check)
    app = create_app(_app_config())
    response = app.test_client().get("/healthz")

    assert response.status_code == 200
    assert response.get_json() == {"status": "ok"}
    assert called == [MYSQL_CONFIG]


def test_healthz_returns_generic_503_on_database_failure(monkeypatch):
    from dashboard.app import create_app
    from dashboard.queries import DashboardDatabaseError

    def fake_check(config: MySQLConfig) -> None:
        raise DashboardDatabaseError(
            "mysql://reader:super-secret-password@db.example.test"
        )

    monkeypatch.setattr("dashboard.app.check_database", fake_check)
    app = create_app(_app_config())
    response = app.test_client().get("/healthz")

    assert response.status_code == 503
    assert response.get_json() == {"error": "database_unavailable"}
    assert "super-secret-password" not in response.get_data(as_text=True)
    assert "db.example.test" not in response.get_data(as_text=True)


def test_frontend_script_contract_prevents_overlap_and_unsafe_html():
    script = (
        PROJECT_ROOT / "dashboard" / "static" / "dashboard.js"
    ).read_text(encoding="utf-8")

    assert 'fetch("/api/dashboard"' in script
    assert "setTimeout" in script
    assert "setInterval" not in script
    assert "inFlight" in script
    assert "textContent" in script
    assert "innerHTML" not in script
    assert "lastSnapshot" in script
    assert "error-banner" in script
    assert "hidden" in script


def test_cli_accepts_config_host_and_port(monkeypatch):
    from dashboard import app as dashboard_app

    expected_config = _app_config()
    loaded: list[str | None] = []
    run_kwargs: dict[str, Any] = {}

    def fake_load_config(config_path=None):
        loaded.append(config_path)
        return expected_config

    def fake_run(self, **kwargs):
        run_kwargs.update(kwargs)

    monkeypatch.setattr(dashboard_app, "load_config", fake_load_config)
    monkeypatch.setattr(dashboard_app.Flask, "run", fake_run)

    result = dashboard_app.main(
        [
            "--config",
            "configs/local.yaml",
            "--host",
            "0.0.0.0",
            "--port",
            "18050",
        ]
    )

    assert result == 0
    assert loaded == ["configs/local.yaml"]
    assert run_kwargs["host"] == "0.0.0.0"
    assert run_kwargs["port"] == 18050
    assert run_kwargs["debug"] is False
    assert run_kwargs["use_reloader"] is False


def test_cli_rejects_invalid_port_before_starting_server(monkeypatch):
    from dashboard import app as dashboard_app

    called = False

    def fail_if_run(self, **kwargs):
        nonlocal called
        called = True

    monkeypatch.setattr(
        dashboard_app,
        "load_config",
        lambda config_path=None: _app_config(),
    )
    monkeypatch.setattr(dashboard_app.Flask, "run", fail_if_run)

    with pytest.raises(SystemExit) as caught:
        dashboard_app.main(["--port", "0"])

    assert caught.value.code == 2
    assert called is False
