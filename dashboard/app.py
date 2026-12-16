"""Flask application for the read-only S7 credit-default Dashboard."""

from __future__ import annotations

import argparse
from collections.abc import Callable, Sequence
from dataclasses import replace
from pathlib import Path
from typing import Any

from flask import Flask, Response, jsonify, render_template

from credit_default.config import AppConfig, load_config

from dashboard.queries import (
    DashboardDatabaseError,
    check_database,
    fetch_dashboard_snapshot,
)

_DASHBOARD_DIR = Path(__file__).resolve().parent
SnapshotLoader = Callable[..., dict[str, object]]
DatabaseUnavailable = {"error": "database_unavailable"}


def _no_store(response: Response) -> Response:
    response.headers["Cache-Control"] = "no-store"
    return response


def create_app(
    config: AppConfig,
    *,
    snapshot_loader: SnapshotLoader | None = None,
) -> Flask:
    """Create the Dashboard Flask app for one validated AppConfig."""
    app = Flask(
        __name__,
        template_folder=str(_DASHBOARD_DIR / "templates"),
        static_folder=str(_DASHBOARD_DIR / "static"),
        static_url_path="/static",
    )
    app.config["DASHBOARD_CONFIG"] = config

    @app.get("/")
    def index() -> str:
        return render_template(
            "index.html",
            poll_interval_ms=config.dashboard.poll_interval_ms,
            model_version=config.model.model_version,
        )

    @app.get("/healthz")
    def healthz():
        try:
            check_database(config.mysql)
        except Exception:
            return _no_store(jsonify(DatabaseUnavailable)), 503
        return _no_store(jsonify({"status": "ok"})), 200

    @app.get("/api/dashboard")
    def api_dashboard():
        try:
            if snapshot_loader is None:
                snapshot = fetch_dashboard_snapshot(
                    config.mysql,
                    model_version=config.model.model_version,
                    prediction_limit=config.dashboard.recent_predictions_limit,
                    window_limit=config.dashboard.recent_windows_limit,
                )
            else:
                snapshot = snapshot_loader(
                    config.mysql,
                    model_version=config.model.model_version,
                    prediction_limit=config.dashboard.recent_predictions_limit,
                    window_limit=config.dashboard.recent_windows_limit,
                )
        except DashboardDatabaseError:
            return _no_store(jsonify(DatabaseUnavailable)), 503
        except Exception:
            return _no_store(jsonify(DatabaseUnavailable)), 503
        return _no_store(jsonify(snapshot)), 200

    return app


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run the read-only S7 credit-default Dashboard."
    )
    parser.add_argument(
        "--config",
        help="YAML configuration path (default: configs/<APP_ENV>.yaml).",
    )
    parser.add_argument(
        "--host",
        help="Override dashboard.host for this process.",
    )
    parser.add_argument(
        "--port",
        type=int,
        help="Override dashboard.port for this process.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        config = load_config(config_path=args.config)
        if args.host is not None or args.port is not None:
            dashboard = replace(
                config.dashboard,
                host=args.host if args.host is not None else config.dashboard.host,
                port=args.port if args.port is not None else config.dashboard.port,
            )
            config = replace(config, dashboard=dashboard)
    except (FileNotFoundError, OSError, ValueError) as exc:
        parser.error(str(exc))

    app = create_app(config)
    app.run(
        host=config.dashboard.host,
        port=config.dashboard.port,
        debug=False,
        use_reloader=False,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
