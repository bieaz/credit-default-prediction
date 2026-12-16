"""Opt-in real Kafka, Spark S5/S6, MySQL, Flask, and browser integration test for S7."""

from __future__ import annotations

import copy
import json
import math
import os
import re
import shutil
import signal
import socket
import subprocess
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pymysql
import pytest
import yaml
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient

from credit_default.config import (
    PROJECT_ROOT,
    AppConfig,
    MySQLConfig,
    load_config,
)
from credit_default.mysql_io import (
    STREAM_PREDICTIONS_STAGE_TABLE,
    STREAM_PREDICTIONS_TABLE,
    STREAM_WINDOW_METRICS_STAGE_TABLE,
    STREAM_WINDOW_METRICS_TABLE,
)
from credit_default.replay import format_kafka_timestamp
from credit_default.schemas import (
    PREDICTION_MESSAGE_SCHEMA_VERSION,
    RAW_MESSAGE_COLUMNS,
    RAW_MESSAGE_SCHEMA_VERSION,
    RISK_BANDS,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_S7_INTEGRATION") != "1",
    reason="set RUN_S7_INTEGRATION=1 to run against real Kafka, MySQL, Spark, Flask, and Firefox",
)

SHANGHAI_TZ = timezone(timedelta(hours=8))
MAIN_WINDOW_DURATION = "10 seconds"
MAIN_WATERMARK_DELAY = "20 seconds"
ALT_WINDOW_DURATION = "5 seconds"
ALT_WATERMARK_DELAY = "10 seconds"
POLL_INTERVAL_MS = 500
COMMAND_TIMEOUT_SECONDS = 300
FLASK_STARTUP_TIMEOUT_SECONDS = 60
BROWSER_WAIT_TIMEOUT_SECONDS = 30
MODEL_VERSION_PATTERN = re.compile(r"s7-it-[0-9a-f]{12}")
COMPLETED_STATUS_PATTERN = re.compile(
    r"application_id=(?P<application_id>\S+)\s+"
    r"stream_status=completed\s+exit_code=0"
)
S5_BATCH_SUMMARY_PATTERN = re.compile(
    r"batch_id=(?P<batch_id>\d+)\s+"
    r"input_count=(?P<input_count>\d+)\s+"
    r"valid_count=(?P<valid_count>\d+)\s+"
    r"invalid_count=(?P<invalid_count>\d+)\s+"
    r"mysql_inserted_count=(?P<mysql_inserted_count>\d+)\s+"
    r"kafka_published_count=(?P<kafka_published_count>\d+)\s+"
    r"prediction_time=(?P<prediction_time>\S+)"
)
S6_BATCH_SUMMARY_PATTERN = re.compile(
    r"batch_id=(?P<batch_id>\d+)\s+"
    r"window_count=(?P<window_count>\d+)\s+"
    r"mysql_inserted_count=(?P<mysql_inserted_count>\d+)"
)

FEATURE_PROFILES = (
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.05,
        "age": 28,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 50.0,
        "MonthlyIncome": 8000.0,
        "NumberOfOpenCreditLinesAndLoans": 2,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 0,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 0,
    },
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.98,
        "age": 55,
        "NumberOfTime30-59DaysPastDueNotWorse": 4,
        "DebtRatio": 4500.0,
        "MonthlyIncome": 2500.0,
        "NumberOfOpenCreditLinesAndLoans": 9,
        "NumberOfTimes90DaysLate": 2,
        "NumberRealEstateLoansOrLines": 2,
        "NumberOfTime60-89DaysPastDueNotWorse": 2,
        "NumberOfDependents": 4,
    },
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.42,
        "age": 39,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 300.0,
        "MonthlyIncome": 4500.0,
        "NumberOfOpenCreditLinesAndLoans": 5,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 2,
    },
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.75,
        "age": 46,
        "NumberOfTime30-59DaysPastDueNotWorse": 1,
        "DebtRatio": 1500.0,
        "MonthlyIncome": 3800.0,
        "NumberOfOpenCreditLinesAndLoans": 7,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 1,
        "NumberOfTime60-89DaysPastDueNotWorse": 1,
        "NumberOfDependents": 2,
    },
    {
        "RevolvingUtilizationOfUnsecuredLines": 0.01,
        "age": 32,
        "NumberOfTime30-59DaysPastDueNotWorse": 0,
        "DebtRatio": 20.0,
        "MonthlyIncome": 12000.0,
        "NumberOfOpenCreditLinesAndLoans": 3,
        "NumberOfTimes90DaysLate": 0,
        "NumberRealEstateLoansOrLines": 0,
        "NumberOfTime60-89DaysPastDueNotWorse": 0,
        "NumberOfDependents": 1,
    },
)

PREDICTION_COLUMNS = (
    "schema_version",
    "application_id",
    "event_time",
    "ingest_time",
    "prediction_time",
    "probability_default",
    "prediction",
    "risk_band",
    "model_version",
)
WINDOW_COLUMNS = (
    "window_start",
    "window_end",
    "model_version",
    "event_count",
    "default_count",
    "avg_probability_default",
    "low_risk_count",
    "medium_risk_count",
    "high_risk_count",
)


@dataclass(frozen=True)
class _Topics:
    raw: str
    prediction: str
    smoke: str


@dataclass(frozen=True)
class _RunResult:
    returncode: int
    stdout: str
    stderr: str


class _FirefoxDriver:
    """Minimal stdlib WebDriver client for the installed geckodriver/Firefox."""

    def __init__(self, log_path: Path) -> None:
        self._log_path = log_path
        self._port = _free_port()
        self._process: subprocess.Popen[str] | None = None
        self._session_id: str | None = None

    @property
    def port(self) -> int:
        return self._port

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, object] | None = None,
        *,
        timeout: float = 60.0,
    ) -> object:
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(
            f"http://127.0.0.1:{self._port}{path}",
            data=data,
            headers={"Content-Type": "application/json"},
            method=method,
        )
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode("utf-8", errors="replace")
            raise AssertionError(
                f"WebDriver {method} {path} failed with HTTP {exc.code}: {detail}"
            ) from exc
        if not isinstance(body, dict) or "value" not in body:
            raise AssertionError(f"unexpected WebDriver response: {body!r}")
        return body["value"]

    def start(self) -> None:
        geckodriver = shutil.which("geckodriver")
        if geckodriver is None:
            candidate = Path("/snap/bin/geckodriver")
            geckodriver = str(candidate) if candidate.is_file() else None
        if geckodriver is None:
            pytest.fail("S7 browser integration requires geckodriver")
        with self._log_path.open("w", encoding="utf-8") as log:
            self._process = subprocess.Popen(
                [geckodriver, "--port", str(self._port), "--log", "warn"],
                cwd=PROJECT_ROOT,
                stdout=log,
                stderr=subprocess.STDOUT,
                text=True,
                start_new_session=True,
            )
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            if self._process.poll() is not None:
                pytest.fail(
                    "geckodriver exited before opening its port: "
                    + _read_log_tail(self._log_path)
                )
            try:
                with socket.create_connection(("127.0.0.1", self._port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.1)
        else:
            pytest.fail("timed out waiting for geckodriver port")

        value = self._request(
            "POST",
            "/session",
            {
                "capabilities": {
                    "alwaysMatch": {
                        "browserName": "firefox",
                        "moz:firefoxOptions": {"args": ["-headless"]},
                    }
                }
            },
            timeout=90.0,
        )
        if not isinstance(value, dict) or not isinstance(value.get("sessionId"), str):
            pytest.fail(f"unexpected Firefox session response: {value!r}")
        self._session_id = value["sessionId"]

    def navigate(self, url: str) -> None:
        assert self._session_id is not None
        self._request("POST", f"/session/{self._session_id}/url", {"url": url})

    def execute(self, script: str, *args: object) -> object:
        assert self._session_id is not None
        return self._request(
            "POST",
            f"/session/{self._session_id}/execute/sync",
            {"script": script, "args": list(args)},
        )

    def quit(self) -> None:
        if self._session_id is not None:
            try:
                self._request("DELETE", f"/session/{self._session_id}", timeout=30.0)
            except Exception:
                pass
            self._session_id = None
        if self._process is not None:
            _stop_process_group(self._process)
            self._process = None

    def __enter__(self) -> _FirefoxDriver:
        self.start()
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.quit()


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _read_log_tail(path: Path, limit: int = 4000) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")[-limit:]
    except OSError:
        return "(log unavailable)"


def _stop_process_group(process: subprocess.Popen[Any], timeout: float = 15.0) -> None:
    if process.poll() is not None:
        return
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=timeout)
        return
    except subprocess.TimeoutExpired:
        pass
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        return
    process.wait(timeout=5.0)


def _wait_port_closed(host: str, port: int, *, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=0.2):
                pass
        except OSError:
            return
        time.sleep(0.1)
    raise AssertionError(f"port {host}:{port} is still open after process shutdown")


def _http_json(
    url: str,
    *,
    timeout: float = 5.0,
    expected_status: int = 200,
) -> tuple[dict[str, Any], Any]:
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            status = response.status
            headers = response.headers
            payload = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise AssertionError(
            f"GET {url} returned HTTP {exc.code}: {body[-1000:]}"
        ) from exc
    assert status == expected_status
    assert isinstance(payload, dict)
    return payload, headers


def _start_flask(
    config_path: Path,
    *,
    host: str,
    port: int,
    log_path: Path,
) -> subprocess.Popen[str]:
    with log_path.open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [
                "bash",
                str(PROJECT_ROOT / "scripts/run_dashboard.sh"),
                str(config_path),
                "--host",
                host,
                "--port",
                str(port),
            ],
            cwd=PROJECT_ROOT,
            stdout=log,
            stderr=subprocess.STDOUT,
            text=True,
            start_new_session=True,
        )
    deadline = time.monotonic() + FLASK_STARTUP_TIMEOUT_SECONDS
    health_url = f"http://{host}:{port}/healthz"
    while time.monotonic() < deadline:
        if process.poll() is not None:
            pytest.fail(
                f"Dashboard process exited early with code {process.returncode}: "
                + _read_log_tail(log_path)
            )
        try:
            payload, _ = _http_json(health_url, timeout=2.0)
        except (OSError, AssertionError):
            time.sleep(0.25)
            continue
        if payload.get("status") == "ok":
            return process
        time.sleep(0.25)
    _stop_process_group(process)
    pytest.fail(
        "timed out waiting for Dashboard /healthz: " + _read_log_tail(log_path)
    )


def _browser_state(driver: _FirefoxDriver) -> dict[str, object]:
    value = driver.execute(
        """
        const count = document.getElementById("prediction-count");
        const windows = document.getElementById("completed-window-count");
        return {
          ready: document.readyState,
          echarts: typeof window.echarts,
          modelVersion: document.getElementById("model-version")?.textContent?.trim() ?? "",
          predictionCount: count?.textContent?.trim() ?? "",
          completedWindowCount: windows?.textContent?.trim() ?? "",
          latestWindowModel:
            document.getElementById("latest-window-model")?.textContent?.trim() ?? "",
          latestWindowEvents:
            document.getElementById("latest-window-events")?.textContent?.trim() ?? "",
          databaseStatus:
            document.getElementById("database-status")?.textContent?.trim() ?? "",
          riskCanvas: document.querySelectorAll("#risk-chart canvas").length,
          trendCanvas: document.querySelectorAll("#trend-chart canvas").length,
          resources: performance
            .getEntriesByType("resource")
            .map((entry) => entry.name),
          pollInterval: document.body.dataset.pollIntervalMs ?? ""
        };
        """
    )
    if not isinstance(value, dict):
        raise AssertionError(f"unexpected browser state: {value!r}")
    return value


def _wait_for_browser_state(
    driver: _FirefoxDriver,
    predicate,
    *,
    timeout: float = BROWSER_WAIT_TIMEOUT_SECONDS,
) -> dict[str, object]:
    deadline = time.monotonic() + timeout
    last_state: dict[str, object] = {}
    while time.monotonic() < deadline:
        last_state = _browser_state(driver)
        if predicate(last_state):
            return last_state
        time.sleep(0.25)
    raise AssertionError(f"browser state did not reach expectation: {last_state}")


def _as_count(value: object) -> int:
    return int(str(value).replace(",", ""))


def _make_consumer(bootstrap_servers: str) -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=bootstrap_servers,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        request_timeout_ms=15000,
    )


def _topic_partitions(
    consumer: KafkaConsumer,
    topic: str,
    *,
    timeout_seconds: float = 20.0,
) -> list[int]:
    deadline = time.monotonic() + timeout_seconds
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            consumer.topics()
            partitions = consumer.partitions_for_topic(topic)
            if partitions:
                return sorted(partitions)
        except Exception as exc:  # pragma: no cover - diagnostic path
            last_error = exc
        time.sleep(0.25)
    detail = f"; last_error={last_error}" if last_error is not None else ""
    raise AssertionError(f"Kafka topic {topic!r} has no available partitions{detail}")


def _end_offsets(consumer: KafkaConsumer, topic: str) -> dict[TopicPartition, int]:
    partitions = _topic_partitions(consumer, topic)
    assignments = [TopicPartition(topic, partition) for partition in partitions]
    consumer.assign(assignments)
    offsets = consumer.end_offsets(assignments)
    return {assignment: int(offset) for assignment, offset in offsets.items()}


def _wait_for_topic_rows(
    consumer: KafkaConsumer,
    topic: str,
    *,
    expected_rows: int,
    timeout_seconds: float = 20.0,
) -> None:
    deadline = time.monotonic() + timeout_seconds
    observed: int | None = None
    while time.monotonic() < deadline:
        observed = sum(_end_offsets(consumer, topic).values())
        if observed == expected_rows:
            return
        if observed > expected_rows:
            break
        time.sleep(0.25)
    raise AssertionError(
        f"expected {expected_rows} Kafka rows on {topic!r}; observed={observed}"
    )


def _make_topics(suffix: str) -> tuple[_Topics, _Topics]:
    return (
        _Topics(
            raw=f"credit-applications-s7-it-{suffix}",
            prediction=f"credit-predictions-s7-it-{suffix}",
            smoke=f"credit-applications-smoke-s7-it-{suffix}",
        ),
        _Topics(
            raw=f"credit-applications-s7-alt-it-{suffix}",
            prediction=f"credit-predictions-s7-alt-it-{suffix}",
            smoke=f"credit-applications-smoke-s7-alt-it-{suffix}",
        ),
    )


def _create_topics(admin: KafkaAdminClient, topic_names: list[str]) -> None:
    admin.create_topics(
        {
            topic_name: {"num_partitions": 1, "replication_factor": 1}
            for topic_name in topic_names
        },
        timeout_ms=15000,
        wait_for_metadata=True,
    )


def _delete_topics(admin: KafkaAdminClient, topic_names: list[str]) -> None:
    try:
        if topic_names:
            admin.delete_topics(topic_names, timeout_ms=15000)
    except Exception as exc:  # pragma: no cover - cleanup diagnostics only
        print(f"warning: S7 Kafka cleanup failed: {type(exc).__name__}")
    finally:
        admin.close()


def _init_mysql() -> None:
    completed = subprocess.run(
        ["bash", str(PROJECT_ROOT / "scripts/init_mysql.sh")],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    if completed.returncode != 0:
        raise AssertionError(
            f"init_mysql.sh failed with exit code {completed.returncode}: "
            f"{completed.stderr[-1000:]}"
        )


def _mysql_connect(config: MySQLConfig):
    return pymysql.connect(
        host=config.host,
        port=config.port,
        database=config.database,
        user=config.user,
        password=config.password,
        autocommit=True,
        cursorclass=pymysql.cursors.DictCursor,
        connect_timeout=5,
        read_timeout=30,
        write_timeout=30,
        charset="utf8mb4",
    )


def _mysql_rows(
    config: MySQLConfig,
    sql: str,
    params: tuple[object, ...] = (),
) -> list[dict[str, Any]]:
    connection = _mysql_connect(config)
    try:
        with connection.cursor() as cursor:
            cursor.execute(sql, params)
            return [dict(row) for row in cursor.fetchall()]
    finally:
        connection.close()


def _mysql_scalar(
    config: MySQLConfig,
    sql: str,
    params: tuple[object, ...] = (),
) -> int:
    rows = _mysql_rows(config, sql, params)
    assert len(rows) == 1
    value = next(iter(rows[0].values()))
    return int(value)


def _mysql_model_counts(
    config: MySQLConfig,
    model_version: str,
) -> tuple[int, int]:
    prediction_count = _mysql_scalar(
        config,
        f"SELECT COUNT(*) FROM {STREAM_PREDICTIONS_TABLE} "
        "WHERE model_version = %s",
        (model_version,),
    )
    window_count = _mysql_scalar(
        config,
        f"SELECT COUNT(*) FROM {STREAM_WINDOW_METRICS_TABLE} "
        "WHERE model_version = %s",
        (model_version,),
    )
    return prediction_count, window_count


def _mysql_non_test_counts(
    config: MySQLConfig,
    model_version: str,
) -> tuple[int, int]:
    prediction_count = _mysql_scalar(
        config,
        f"SELECT COUNT(*) FROM {STREAM_PREDICTIONS_TABLE} "
        "WHERE model_version <> %s",
        (model_version,),
    )
    window_count = _mysql_scalar(
        config,
        f"SELECT COUNT(*) FROM {STREAM_WINDOW_METRICS_TABLE} "
        "WHERE model_version <> %s",
        (model_version,),
    )
    return prediction_count, window_count


def _mysql_predictions(
    config: MySQLConfig,
    model_version: str,
) -> list[dict[str, Any]]:
    rows = _mysql_rows(
        config,
        "SELECT schema_version, application_id, event_time, ingest_time, "
        "prediction_time, probability_default, prediction, risk_band, "
        f"model_version FROM {STREAM_PREDICTIONS_TABLE} "
        "WHERE model_version = %s "
        "ORDER BY prediction_time DESC, application_id DESC",
        (model_version,),
    )
    assert all(tuple(row) == PREDICTION_COLUMNS for row in rows)
    return rows


def _mysql_windows(
    config: MySQLConfig,
    model_version: str,
) -> list[dict[str, Any]]:
    rows = _mysql_rows(
        config,
        "SELECT window_start, window_end, model_version, event_count, "
        "default_count, avg_probability_default, low_risk_count, "
        "medium_risk_count, high_risk_count "
        f"FROM {STREAM_WINDOW_METRICS_TABLE} "
        "WHERE model_version = %s "
        "ORDER BY window_start ASC, window_end ASC",
        (model_version,),
    )
    assert all(tuple(row) == WINDOW_COLUMNS for row in rows)
    return rows


def _cleanup_mysql_rows(config: MySQLConfig, model_version: str) -> None:
    assert MODEL_VERSION_PATTERN.fullmatch(model_version)
    connection = None
    try:
        connection = _mysql_connect(config)
        with connection.cursor() as cursor:
            for table_name in (
                STREAM_PREDICTIONS_TABLE,
                STREAM_PREDICTIONS_STAGE_TABLE,
                STREAM_WINDOW_METRICS_TABLE,
                STREAM_WINDOW_METRICS_STAGE_TABLE,
            ):
                cursor.execute(
                    f"DELETE FROM {table_name} WHERE model_version = %s",
                    (model_version,),
                )
    except Exception as exc:  # pragma: no cover - cleanup diagnostics only
        print(f"warning: S7 MySQL cleanup failed: {type(exc).__name__}")
    finally:
        if connection is not None:
            connection.close()


def _prepare_model_and_config(
    *,
    source_config: AppConfig,
    workspace: Path,
    model_version: str,
    main_topics: _Topics,
    alt_topics: _Topics,
) -> tuple[Path, Path, Path, float]:
    model_dir = workspace / "model"
    shutil.copytree(source_config.model.output_dir, model_dir)
    metadata_path = model_dir / "metadata.json"
    metadata = json.loads(metadata_path.read_text(encoding="utf-8"))
    metadata["model_version"] = model_version
    metadata_path.write_text(
        json.dumps(metadata, ensure_ascii=False, indent=2) + "\n",
        encoding="utf-8",
    )
    threshold = float(metadata["decision_threshold"])

    raw_config = yaml.safe_load(
        (PROJECT_ROOT / "configs/local.yaml").read_text(encoding="utf-8")
    )
    assert isinstance(raw_config, dict)

    def write_config(
        path: Path,
        topics: _Topics,
        *,
        include_dashboard: bool,
    ) -> None:
        updated = copy.deepcopy(raw_config)
        updated["kafka"]["raw_topic"] = topics.raw
        updated["kafka"]["prediction_topic"] = topics.prediction
        updated["kafka"]["smoke_topic"] = topics.smoke
        updated["model"]["model_version"] = model_version
        updated["model"]["output_dir"] = str(model_dir)
        if include_dashboard:
            updated["dashboard"]["host"] = "127.0.0.1"
            updated["dashboard"]["port"] = 8050
            updated["dashboard"]["poll_interval_ms"] = POLL_INTERVAL_MS
            updated["dashboard"]["recent_predictions_limit"] = 10
            updated["dashboard"]["recent_windows_limit"] = 12
        path.write_text(
            yaml.safe_dump(updated, allow_unicode=True, sort_keys=False),
            encoding="utf-8",
        )

    main_config_path = workspace / "main.yaml"
    alt_config_path = workspace / "alt.yaml"
    write_config(main_config_path, main_topics, include_dashboard=True)
    write_config(alt_config_path, alt_topics, include_dashboard=False)
    return main_config_path, alt_config_path, model_dir, threshold


def _runtime_env(topics: _Topics) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "SPARK_MASTER": "local[2]",
            "KAFKA_RAW_TOPIC": topics.raw,
            "KAFKA_PREDICTION_TOPIC": topics.prediction,
            "KAFKA_SMOKE_TOPIC": topics.smoke,
        }
    )
    return env


def _safe_output(text: str, secret: str | None) -> str:
    sanitized = text.replace(secret, "***") if secret else text
    return sanitized[-4000:]


def _run_subprocess_or_fail(
    command: list[str],
    *,
    env: dict[str, str],
    secret: str | None,
    description: str,
) -> _RunResult:
    completed = subprocess.run(
        command,
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=COMMAND_TIMEOUT_SECONDS,
    )
    result = _RunResult(
        returncode=completed.returncode,
        stdout=completed.stdout,
        stderr=completed.stderr,
    )
    if result.returncode != 0:
        raise AssertionError(
            f"{description} failed with exit code {result.returncode}: "
            f"{_safe_output(result.stdout + chr(10) + result.stderr, secret)}"
        )
    if secret:
        assert secret not in result.stdout
        assert secret not in result.stderr
    assert COMPLETED_STATUS_PATTERN.search(result.stdout + "\n" + result.stderr)
    return result


def _run_s5(
    *,
    config_path: Path,
    checkpoint_path: str | Path,
    topics: _Topics,
    mysql_config: MySQLConfig,
) -> _RunResult:
    return _run_subprocess_or_fail(
        [
            "bash",
            str(PROJECT_ROOT / "scripts/run_stream.sh"),
            str(config_path),
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "earliest",
            "--once",
        ],
        env=_runtime_env(topics),
        secret=mysql_config.password,
        description="run_stream.sh",
    )


def _run_s6(
    *,
    config_path: Path,
    checkpoint_path: str | Path,
    topics: _Topics,
    mysql_config: MySQLConfig,
    window_duration: str,
    watermark_delay: str,
) -> _RunResult:
    return _run_subprocess_or_fail(
        [
            "bash",
            str(PROJECT_ROOT / "scripts/run_window.sh"),
            str(config_path),
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "earliest",
            "--window-duration",
            window_duration,
            "--watermark-delay",
            watermark_delay,
            "--once",
        ],
        env=_runtime_env(topics),
        secret=mysql_config.password,
        description="run_window.sh",
    )


def _s5_counts(result: _RunResult) -> tuple[int, int, int]:
    combined = result.stdout + "\n" + result.stderr
    valid_count = 0
    inserted_count = 0
    published_count = 0
    matches = list(S5_BATCH_SUMMARY_PATTERN.finditer(combined))
    assert matches, "run_stream.sh output did not contain a batch summary"
    for match in matches:
        valid_count += int(match.group("valid_count"))
        inserted_count += int(match.group("mysql_inserted_count"))
        published_count += int(match.group("kafka_published_count"))
    return valid_count, inserted_count, published_count


def _s6_counts(result: _RunResult) -> tuple[int, int]:
    combined = result.stdout + "\n" + result.stderr
    window_count = 0
    inserted_count = 0
    matches = list(S6_BATCH_SUMMARY_PATTERN.finditer(combined))
    assert matches, "run_window.sh output did not contain a batch summary"
    for match in matches:
        window_count += int(match.group("window_count"))
        inserted_count += int(match.group("mysql_inserted_count"))
    return window_count, inserted_count


def _make_raw_event(
    *,
    application_id: str,
    base_time: datetime,
    offset_seconds: int,
    profile_index: int,
) -> dict[str, object]:
    event_time = base_time + timedelta(seconds=offset_seconds)
    ingest_time = event_time + timedelta(seconds=2)
    event: dict[str, object] = {
        "schema_version": RAW_MESSAGE_SCHEMA_VERSION,
        "application_id": application_id,
        "event_time": format_kafka_timestamp(event_time),
        "ingest_time": format_kafka_timestamp(ingest_time),
        **FEATURE_PROFILES[profile_index % len(FEATURE_PROFILES)],
    }
    return {column: event[column] for column in RAW_MESSAGE_COLUMNS}


def _encode_event(event: dict[str, object]) -> bytes:
    return json.dumps(
        event,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def _produce_raw_events(
    producer: KafkaProducer,
    topic: str,
    events: list[dict[str, object]],
) -> None:
    for event in events:
        application_id = str(event["application_id"])
        producer.send(
            topic,
            key=application_id.encode("utf-8"),
            value=_encode_event(event),
        ).get(timeout=30)
    producer.flush()


def _event_time(event: dict[str, object]) -> datetime:
    return datetime.fromisoformat(str(event["event_time"]))


def _assert_floats_approx(
    actual: dict[str, Any],
    expected: dict[str, Any],
    *,
    float_fields: set[str],
) -> None:
    assert set(actual) == set(expected)
    for field in expected:
        if field in float_fields:
            actual_value = actual[field]
            expected_value = expected[field]
            if expected_value is None:
                assert actual_value is None
            else:
                assert actual_value == pytest.approx(expected_value, abs=1e-9)
        else:
            assert actual[field] == expected[field]


def _assert_snapshot_matches_mysql(
    snapshot: dict[str, Any],
    *,
    predictions: list[dict[str, Any]],
    windows: list[dict[str, Any]],
    model_version: str,
    prediction_limit: int,
    window_limit: int,
) -> None:
    assert set(snapshot) == {
        "model_version",
        "generated_at",
        "summary",
        "risk_distribution",
        "windows",
        "latest_window",
        "recent_predictions",
    }
    assert snapshot["model_version"] == model_version
    assert datetime.fromisoformat(snapshot["generated_at"]).utcoffset() == timedelta(
        hours=8
    )

    expected_risk = {
        band: sum(1 for row in predictions if row["risk_band"] == band)
        for band in RISK_BANDS
    }
    expected_avg = (
        sum(float(row["probability_default"]) for row in predictions)
        / len(predictions)
        if predictions
        else None
    )
    expected_latest_prediction = max(
        (row["prediction_time"] for row in predictions),
        default=None,
    )
    expected_latest_window = max(
        (row["window_end"] for row in windows),
        default=None,
    )
    assert snapshot["summary"]["prediction_count"] == len(predictions)
    assert snapshot["summary"]["completed_window_count"] == len(windows)
    assert snapshot["summary"]["latest_prediction_time"] == expected_latest_prediction
    assert snapshot["summary"]["latest_window_end"] == expected_latest_window
    if expected_avg is None:
        assert snapshot["summary"]["avg_probability_default"] is None
    else:
        assert snapshot["summary"]["avg_probability_default"] == pytest.approx(
            expected_avg,
            abs=1e-9,
        )
    assert snapshot["risk_distribution"] == expected_risk

    expected_predictions = predictions[:prediction_limit]
    assert len(snapshot["recent_predictions"]) == len(expected_predictions)
    for actual, expected in zip(
        snapshot["recent_predictions"],
        expected_predictions,
        strict=True,
    ):
        _assert_floats_approx(
            actual,
            expected,
            float_fields={"probability_default"},
        )

    expected_windows = windows[-window_limit:]
    assert len(snapshot["windows"]) == len(expected_windows)
    for actual, expected in zip(
        snapshot["windows"],
        expected_windows,
        strict=True,
    ):
        _assert_floats_approx(
            actual,
            expected,
            float_fields={"avg_probability_default"},
        )
    assert snapshot["latest_window"] == (
        snapshot["windows"][-1] if snapshot["windows"] else None
    )


def _assert_prediction_contract(
    predictions: list[dict[str, Any]],
    *,
    model_version: str,
    decision_threshold: float,
) -> None:
    assert predictions
    for row in predictions:
        assert row["schema_version"] == PREDICTION_MESSAGE_SCHEMA_VERSION
        assert row["model_version"] == model_version
        probability = float(row["probability_default"])
        assert math.isfinite(probability)
        assert 0.0 <= probability <= 1.0
        prediction = int(row["prediction"])
        assert prediction in {0, 1}
        assert prediction == (1 if probability >= decision_threshold else 0)
        expected_band = (
            "LOW"
            if probability < 0.20
            else "HIGH"
            if probability >= decision_threshold
            else "MEDIUM"
        )
        assert row["risk_band"] == expected_band


def _assert_window_aggregates_match_predictions(
    windows: list[dict[str, Any]],
    predictions: list[dict[str, Any]],
) -> None:
    for window in windows:
        start = datetime.fromisoformat(window["window_start"])
        end = datetime.fromisoformat(window["window_end"])
        members = [
            row
            for row in predictions
            if start <= datetime.fromisoformat(row["event_time"]) < end
        ]
        assert window["event_count"] == len(members)
        assert window["default_count"] == sum(
            int(row["prediction"]) for row in members
        )
        expected_avg = (
            sum(float(row["probability_default"]) for row in members) / len(members)
            if members
            else None
        )
        if expected_avg is None:
            assert window["avg_probability_default"] is None
        else:
            assert window["avg_probability_default"] == pytest.approx(
                expected_avg,
                abs=1e-9,
            )
        for band in RISK_BANDS:
            field_name = f"{band.lower()}_risk_count"
            assert window[field_name] == sum(
                1 for row in members if row["risk_band"] == band
            )


def _get_dashboard_snapshot(base_url: str) -> dict[str, Any]:
    snapshot, headers = _http_json(f"{base_url}/api/dashboard")
    assert headers.get("Cache-Control") == "no-store"
    assert isinstance(snapshot, dict)
    return snapshot


def _without_generated_at(snapshot: dict[str, Any]) -> dict[str, Any]:
    return {key: value for key, value in snapshot.items() if key != "generated_at"}


def test_real_s7_dashboard_e2e_restart_polling_and_reparameterization(
    tmp_path: Path,
) -> None:
    source_config = load_config(config_path=PROJECT_ROOT / "configs/local.yaml")
    assert source_config.model.output_dir.is_dir()
    _init_mysql()

    suffix = uuid.uuid4().hex[:12]
    model_version = f"s7-it-{suffix}"
    assert MODEL_VERSION_PATTERN.fullmatch(model_version)
    minute_offset = int(suffix, 16) % (24 * 60)
    main_base = datetime(2026, 12, 17, 0, 0, tzinfo=SHANGHAI_TZ) + timedelta(
        minutes=minute_offset
    )
    alt_base = main_base + timedelta(days=2)

    workspace = tmp_path / f"s7-workspace-{suffix}"
    workspace.mkdir()
    main_topics, alt_topics = _make_topics(suffix)
    topic_names = [
        main_topics.raw,
        main_topics.prediction,
        main_topics.smoke,
        alt_topics.raw,
        alt_topics.prediction,
        alt_topics.smoke,
    ]
    main_config_path, alt_config_path, _model_dir, threshold = (
        _prepare_model_and_config(
            source_config=source_config,
            workspace=workspace,
            model_version=model_version,
            main_topics=main_topics,
            alt_topics=alt_topics,
        )
    )

    main_prefix = f"s7-it-{suffix}-main"
    alt_prefix = f"s7-it-{suffix}-alt"
    main_initial = [
        _make_raw_event(
            application_id=f"{main_prefix}-{index}",
            base_time=main_base,
            offset_seconds=offset,
            profile_index=index,
        )
        for index, offset in enumerate((1, 3, 5, 11, 14))
    ]
    main_advance = _make_raw_event(
        application_id=f"{main_prefix}-advance",
        base_time=main_base,
        offset_seconds=45,
        profile_index=5,
    )
    alt_initial = [
        _make_raw_event(
            application_id=f"{alt_prefix}-{index}",
            base_time=alt_base,
            offset_seconds=offset,
            profile_index=index + 1,
        )
        for index, offset in enumerate((1, 2, 6, 7))
    ]
    alt_advance = _make_raw_event(
        application_id=f"{alt_prefix}-advance",
        base_time=alt_base,
        offset_seconds=25,
        profile_index=1,
    )
    assert len(main_initial) == 5
    assert len(alt_initial) == 4

    # Local Spark resolves schemeless paths through Hadoop's fs.defaultFS,
    # which may point at an unavailable HDFS; explicit file URIs keep these
    # isolated checkpoints on the local filesystem.
    main_stream_checkpoint = (workspace / "main-s5-checkpoint").as_uri()
    main_window_checkpoint = (workspace / "main-s6-checkpoint").as_uri()
    alt_stream_checkpoint = (workspace / "alt-s5-checkpoint").as_uri()
    alt_window_checkpoint = (workspace / "alt-s6-checkpoint").as_uri()
    dashboard_log = workspace / "dashboard.log"
    geckodriver_log = workspace / "geckodriver.log"
    flask_host = "127.0.0.1"
    flask_port = _free_port()
    flask_url = f"http://{flask_host}:{flask_port}"

    admin: KafkaAdminClient | None = None
    producer: KafkaProducer | None = None
    consumer: KafkaConsumer | None = None
    flask_process: subprocess.Popen[str] | None = None
    driver: _FirefoxDriver | None = None
    topics_created = False
    mysql_ready = False
    keep_workspace = False
    non_test_counts_before: tuple[int, int] | None = None
    default_model_counts_before: tuple[int, int] | None = None

    try:
        non_test_counts_before = _mysql_non_test_counts(
            source_config.mysql,
            model_version,
        )
        default_model_counts_before = _mysql_model_counts(
            source_config.mysql,
            source_config.model.model_version,
        )
        mysql_ready = True

        admin = KafkaAdminClient(
            bootstrap_servers=source_config.kafka.bootstrap_servers,
            client_id=f"s7-it-admin-{suffix}",
            request_timeout_ms=15000,
        )
        producer = KafkaProducer(
            bootstrap_servers=source_config.kafka.bootstrap_servers,
            acks="all",
            linger_ms=0,
            retries=3,
            request_timeout_ms=30000,
            client_id=f"s7-it-producer-{suffix}",
        )
        consumer = _make_consumer(source_config.kafka.bootstrap_servers)

        _create_topics(admin, topic_names)
        topics_created = True
        for topic in topic_names:
            _wait_for_topic_rows(consumer, topic, expected_rows=0)

        # Main phase, run 1: real S5 predicts five raw events and publishes
        # them; real S6 reads them but cannot close either 10-second window.
        _produce_raw_events(producer, main_topics.raw, main_initial)
        _wait_for_topic_rows(
            consumer,
            main_topics.raw,
            expected_rows=len(main_initial),
        )
        s5_main_a = _run_s5(
            config_path=main_config_path,
            checkpoint_path=main_stream_checkpoint,
            topics=main_topics,
            mysql_config=source_config.mysql,
        )
        assert _s5_counts(s5_main_a) == (5, 5, 5)
        _wait_for_topic_rows(
            consumer,
            main_topics.prediction,
            expected_rows=len(main_initial),
        )
        s6_main_a = _run_s6(
            config_path=main_config_path,
            checkpoint_path=main_window_checkpoint,
            topics=main_topics,
            mysql_config=source_config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        assert _s6_counts(s6_main_a) == (0, 0)
        assert _mysql_model_counts(source_config.mysql, model_version) == (5, 0)

        # Start the real Flask process, open the page in real Firefox, and
        # verify offline ECharts rendering and the initial API-backed DOM.
        flask_process = _start_flask(
            main_config_path,
            host=flask_host,
            port=flask_port,
            log_path=dashboard_log,
        )
        initial_snapshot = _get_dashboard_snapshot(flask_url)
        assert initial_snapshot["model_version"] == model_version
        assert initial_snapshot["summary"]["prediction_count"] == 5
        assert initial_snapshot["summary"]["completed_window_count"] == 0

        driver = _FirefoxDriver(geckodriver_log)
        driver.start()
        driver.navigate(f"{flask_url}/")
        browser_initial = _wait_for_browser_state(
            driver,
            lambda state: (
                state["ready"] == "complete"
                and state["echarts"] == "object"
                and int(state["riskCanvas"]) >= 1
                and int(state["trendCanvas"]) >= 1
                and _as_count(state["predictionCount"]) == 5
                and _as_count(state["completedWindowCount"]) == 0
                and state["databaseStatus"] == "正常"
            ),
        )
        assert browser_initial["modelVersion"] == model_version
        assert browser_initial["pollInterval"] == str(POLL_INTERVAL_MS)
        resources = [
            str(resource)
            for resource in browser_initial["resources"]
            if isinstance(resource, str)
        ]
        assert any("/static/vendor/echarts.min.js" in resource for resource in resources)
        assert any("/static/dashboard.js" in resource for resource in resources)
        assert any("/api/dashboard" in resource for resource in resources)
        external_resources = [
            resource
            for resource in resources
            if resource.startswith(("http://", "https://"))
            and not resource.startswith(flask_url)
        ]
        assert external_resources == []

        # Main phase, run 2: append a later event, reuse both checkpoints,
        # and verify real Spark S5/S6 emit two completed windows. Keep the
        # browser open so its polling must refresh the DOM.
        _produce_raw_events(producer, main_topics.raw, [main_advance])
        _wait_for_topic_rows(
            consumer,
            main_topics.raw,
            expected_rows=len(main_initial) + 1,
        )
        s5_main_b = _run_s5(
            config_path=main_config_path,
            checkpoint_path=main_stream_checkpoint,
            topics=main_topics,
            mysql_config=source_config.mysql,
        )
        assert _s5_counts(s5_main_b) == (1, 1, 1)
        _wait_for_topic_rows(
            consumer,
            main_topics.prediction,
            expected_rows=len(main_initial) + 1,
        )
        s6_main_b = _run_s6(
            config_path=main_config_path,
            checkpoint_path=main_window_checkpoint,
            topics=main_topics,
            mysql_config=source_config.mysql,
            window_duration=MAIN_WINDOW_DURATION,
            watermark_delay=MAIN_WATERMARK_DELAY,
        )
        assert _s6_counts(s6_main_b) == (2, 2)
        assert _mysql_model_counts(source_config.mysql, model_version) == (6, 2)

        browser_refreshed = _wait_for_browser_state(
            driver,
            lambda state: (
                _as_count(state["predictionCount"]) == 6
                and _as_count(state["completedWindowCount"]) == 2
                and state["latestWindowModel"] == model_version
                and _as_count(state["latestWindowEvents"]) == 2
                and state["databaseStatus"] == "正常"
            ),
        )
        assert int(browser_refreshed["riskCanvas"]) >= 1
        assert int(browser_refreshed["trendCanvas"]) >= 1
        driver.quit()
        driver = None

        # Stop and restart the real Flask process; the same MySQL rows must
        # remain visible with no regeneration or write.
        before_restart = _get_dashboard_snapshot(flask_url)
        _stop_process_group(flask_process)
        flask_process = None
        _wait_port_closed(flask_host, flask_port)
        flask_process = _start_flask(
            main_config_path,
            host=flask_host,
            port=flask_port,
            log_path=dashboard_log,
        )
        after_restart = _get_dashboard_snapshot(flask_url)
        assert _without_generated_at(after_restart) == _without_generated_at(
            before_restart
        )

        # Alternate phase: use new topics and new checkpoints, and change both
        # window duration and watermark delay. Both new 5-second windows must
        # appear while the two original 10-second windows remain in MySQL.
        _produce_raw_events(producer, alt_topics.raw, alt_initial)
        _wait_for_topic_rows(
            consumer,
            alt_topics.raw,
            expected_rows=len(alt_initial),
        )
        s5_alt_a = _run_s5(
            config_path=alt_config_path,
            checkpoint_path=alt_stream_checkpoint,
            topics=alt_topics,
            mysql_config=source_config.mysql,
        )
        assert _s5_counts(s5_alt_a) == (4, 4, 4)
        _wait_for_topic_rows(
            consumer,
            alt_topics.prediction,
            expected_rows=len(alt_initial),
        )
        s6_alt_a = _run_s6(
            config_path=alt_config_path,
            checkpoint_path=alt_window_checkpoint,
            topics=alt_topics,
            mysql_config=source_config.mysql,
            window_duration=ALT_WINDOW_DURATION,
            watermark_delay=ALT_WATERMARK_DELAY,
        )
        assert _s6_counts(s6_alt_a) == (0, 0)

        _produce_raw_events(producer, alt_topics.raw, [alt_advance])
        _wait_for_topic_rows(
            consumer,
            alt_topics.raw,
            expected_rows=len(alt_initial) + 1,
        )
        s5_alt_b = _run_s5(
            config_path=alt_config_path,
            checkpoint_path=alt_stream_checkpoint,
            topics=alt_topics,
            mysql_config=source_config.mysql,
        )
        assert _s5_counts(s5_alt_b) == (1, 1, 1)
        _wait_for_topic_rows(
            consumer,
            alt_topics.prediction,
            expected_rows=len(alt_initial) + 1,
        )
        s6_alt_b = _run_s6(
            config_path=alt_config_path,
            checkpoint_path=alt_window_checkpoint,
            topics=alt_topics,
            mysql_config=source_config.mysql,
            window_duration=ALT_WINDOW_DURATION,
            watermark_delay=ALT_WATERMARK_DELAY,
        )
        assert _s6_counts(s6_alt_b) == (2, 2)

        predictions = _mysql_predictions(source_config.mysql, model_version)
        windows = _mysql_windows(source_config.mysql, model_version)
        assert len(predictions) == 11
        assert len(windows) == 4
        _assert_prediction_contract(
            predictions,
            model_version=model_version,
            decision_threshold=threshold,
        )
        _assert_window_aggregates_match_predictions(windows, predictions)
        expected_window_intervals = [
            (
                format_kafka_timestamp(main_base),
                format_kafka_timestamp(main_base + timedelta(seconds=10)),
                3,
            ),
            (
                format_kafka_timestamp(main_base + timedelta(seconds=10)),
                format_kafka_timestamp(main_base + timedelta(seconds=20)),
                2,
            ),
            (
                format_kafka_timestamp(alt_base),
                format_kafka_timestamp(alt_base + timedelta(seconds=5)),
                2,
            ),
            (
                format_kafka_timestamp(alt_base + timedelta(seconds=5)),
                format_kafka_timestamp(alt_base + timedelta(seconds=10)),
                2,
            ),
        ]
        observed_window_intervals = [
            (row["window_start"], row["window_end"], row["event_count"])
            for row in windows
        ]
        assert observed_window_intervals == expected_window_intervals
        assert {row["application_id"] for row in predictions} == {
            *[str(event["application_id"]) for event in main_initial],
            str(main_advance["application_id"]),
            *[str(event["application_id"]) for event in alt_initial],
            str(alt_advance["application_id"]),
        }

        final_snapshot = _get_dashboard_snapshot(flask_url)
        _assert_snapshot_matches_mysql(
            final_snapshot,
            predictions=predictions,
            windows=windows,
            model_version=model_version,
            prediction_limit=10,
            window_limit=12,
        )
        assert len(final_snapshot["recent_predictions"]) == 10
        assert final_snapshot["summary"]["prediction_count"] == 11
        assert final_snapshot["summary"]["completed_window_count"] == 4

        # Main and alternate windows coexist, proving that no prior window row
        # was deleted or reset while the new checkpoint/parameters ran.
        assert any(
            row["window_end"] == format_kafka_timestamp(main_base + timedelta(seconds=10))
            for row in final_snapshot["windows"]
        )
        assert any(
            row["window_end"] == format_kafka_timestamp(alt_base + timedelta(seconds=10))
            for row in final_snapshot["windows"]
        )
        assert _mysql_model_counts(source_config.mysql, model_version) == (11, 4)
        assert _mysql_non_test_counts(source_config.mysql, model_version) == non_test_counts_before
        assert _mysql_model_counts(
            source_config.mysql,
            source_config.model.model_version,
        ) == default_model_counts_before
    except Exception:
        keep_workspace = True
        raise
    finally:
        if driver is not None:
            driver.quit()
        if flask_process is not None:
            _stop_process_group(flask_process)
        if producer is not None:
            producer.close(timeout=10)
        if consumer is not None:
            consumer.close()
        if admin is not None:
            if topics_created:
                _delete_topics(admin, topic_names)
            else:
                admin.close()
        if mysql_ready:
            _cleanup_mysql_rows(source_config.mysql, model_version)
        if not keep_workspace:
            shutil.rmtree(workspace, ignore_errors=True)
