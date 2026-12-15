from __future__ import annotations

import csv
import json
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from credit_default.config import (
    PROJECT_ROOT,
    AppConfig,
    KafkaConfig,
    ModelConfig,
    MySQLConfig,
    ReplayConfig,
    SplitConfig,
)
from credit_default.schemas import FEATURE_COLUMNS, LABEL_COLUMN
from jobs import replay_producer

REQUIRED_CLI_OPTIONS = {
    "--config",
    "--input-path",
    "--bootstrap-servers",
    "--topic",
    "--rate",
    "--limit",
    "--loop",
    "--seed",
    "--summary-path",
}
SECRET_PASSWORD = "cli-test-secret-password"
SENTINEL_FEATURE_VALUE = 987654.321


def _features(index: int) -> dict[str, int | float]:
    values: dict[str, int | float] = {
        "RevolvingUtilizationOfUnsecuredLines": 0.25 + index,
        "age": 35 + index,
        "NumberOfTime30-59DaysPastDueNotWorse": index,
        "DebtRatio": 500.5 + index,
        "MonthlyIncome": SENTINEL_FEATURE_VALUE if index == 0 else 4200.0 + index,
        "NumberOfOpenCreditLinesAndLoans": 4 + index,
        "NumberOfTimes90DaysLate": index,
        "NumberRealEstateLoansOrLines": 1 + index,
        "NumberOfTime60-89DaysPastDueNotWorse": index,
        "NumberOfDependents": 2 + index,
    }
    return values


def _write_fixture(path: Path, *, row_count: int = 2) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["", LABEL_COLUMN, *FEATURE_COLUMNS])
        for index in range(row_count):
            features = _features(index)
            writer.writerow(
                [
                    index + 1,
                    index % 2,
                    *[features[column] for column in FEATURE_COLUMNS],
                ]
            )
    return path


def _write_header_only_csv(path: Path) -> Path:
    return _write_fixture(path, row_count=0)


def _app_config(
    tmp_path: Path,
    *,
    raw_test_path: str | None = None,
    bootstrap_servers: str = "127.0.0.1:9092",
    raw_topic: str = "credit_applications",
    prediction_topic: str = "credit_predictions",
    smoke_topic: str = "credit_applications_smoke",
) -> AppConfig:
    return AppConfig(
        app_env="test",
        project_root=tmp_path,
        spark_master="local[2]",
        raw_training_path=(tmp_path / "missing-cs-training.csv").as_uri(),
        raw_test_path=(
            raw_test_path
            if raw_test_path is not None
            else (tmp_path / "missing-cs-test.csv").as_uri()
        ),
        cleaned_data_path=(tmp_path / "cleaned").as_uri(),
        replay_data_path=(tmp_path / "replay").as_uri(),
        split=SplitConfig(
            seed=42,
            train_ratio=0.70,
            validation_ratio=0.15,
            test_ratio=0.15,
        ),
        mysql=MySQLConfig(
            host="127.0.0.1",
            port=3306,
            database="credit_default",
            user="credit_user",
            password=SECRET_PASSWORD,
        ),
        model=ModelConfig(
            model_version="s3-test",
            output_dir=tmp_path / "model",
            utilization_cap=1.3836,
            debt_ratio_cap=6178.0,
            validation_min_recall=0.60,
            threshold_step=0.01,
            lr_reg_param=0.01,
            lr_max_iter=10,
            gbt_max_depth=2,
            gbt_max_iter=2,
            gbt_step_size=0.1,
            seed=42,
        ),
        kafka=KafkaConfig(
            bootstrap_servers=bootstrap_servers,
            raw_topic=raw_topic,
            prediction_topic=prediction_topic,
            smoke_topic=smoke_topic,
            partitions=1,
            replication_factor=1,
        ),
        replay=ReplayConfig(
            start_time=datetime.fromisoformat("2026-12-13T10:00:00+08:00"),
            event_interval_ms=1000,
            late_event_probability=0.0,
            late_event_delay_seconds=0,
            random_seed=20261213,
            rate_per_second=0.0,
        ),
    )


class _Future:
    def __init__(self, *, fail: bool = False) -> None:
        self._fail = fail
        self.ack_timeouts: list[float | None] = []

    def get(self, timeout: float | None = None) -> None:
        self.ack_timeouts.append(timeout)
        if self._fail:
            raise RuntimeError("synthetic ack failure")


class _FakeKafkaProducer:
    instances: list["_FakeKafkaProducer"] = []
    failure_stage: str | None = None
    interrupt = False

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.sent: list[dict[str, Any]] = []
        self.flush_calls = 0
        self.close_calls = 0
        self.futures: list[_Future] = []
        self.__class__.instances.append(self)

    def send(self, topic: str, key: bytes, value: bytes) -> _Future:
        if self.__class__.interrupt:
            raise KeyboardInterrupt
        if self.__class__.failure_stage == "send":
            raise RuntimeError("synthetic send failure")
        self.sent.append({"topic": topic, "key": key, "value": value})
        future = _Future(fail=self.__class__.failure_stage == "ack")
        self.futures.append(future)
        return future

    def flush(self) -> None:
        self.flush_calls += 1

    def close(self) -> None:
        self.close_calls += 1


def _install_config(monkeypatch: pytest.MonkeyPatch, config: AppConfig) -> None:
    monkeypatch.setattr(
        replay_producer,
        "load_config",
        lambda **kwargs: config,
    )


def _install_producer(
    monkeypatch: pytest.MonkeyPatch,
    *,
    failure_stage: str | None = None,
    interrupt: bool = False,
) -> type[_FakeKafkaProducer]:
    class TestProducer(_FakeKafkaProducer):
        pass

    TestProducer.instances = []
    TestProducer.failure_stage = failure_stage
    TestProducer.interrupt = interrupt
    monkeypatch.setattr(replay_producer, "KafkaProducer", TestProducer)
    return TestProducer


def test_cli_help_lists_all_options() -> None:
    parser = replay_producer.build_parser()
    parser_options = {
        option
        for action in parser._actions
        for option in action.option_strings
        if option.startswith("--")
    }
    assert parser_options == REQUIRED_CLI_OPTIONS | {"--help"}

    env = os.environ.copy()
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")
    completed = subprocess.run(
        [sys.executable, "jobs/replay_producer.py", "--help"],
        cwd=PROJECT_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert completed.returncode == 0
    for option in REQUIRED_CLI_OPTIONS:
        assert option in completed.stdout


def test_cli_rejects_prediction_topic(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv")
    _install_config(monkeypatch, _app_config(tmp_path, raw_test_path=csv_path.as_uri()))
    producer_type = _install_producer(monkeypatch)

    exit_code = replay_producer.main(
        [
            "--config",
            "unused.yaml",
            "--input-path",
            str(csv_path),
            "--topic",
            "credit_predictions",
            "--summary-path",
            str(tmp_path / "summary.json"),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert producer_type.instances == []
    assert "prediction" in captured.err.lower()
    assert SECRET_PASSWORD not in captured.out + captured.err
    assert str(SENTINEL_FEATURE_VALUE) not in captured.out + captured.err


def test_cli_validation_errors_return_2(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv")
    empty_csv = _write_header_only_csv(tmp_path / "empty.csv")
    config = _app_config(tmp_path, raw_test_path=csv_path.as_uri())
    _install_config(monkeypatch, config)
    producer_type = _install_producer(monkeypatch)

    invalid_arguments = [
        ["--input-path", "hdfs://cluster/data/cs-test.csv"],
        ["--input-path", str(empty_csv)],
        ["--input-path", str(csv_path), "--limit", "3"],
        ["--input-path", str(csv_path), "--limit", "0"],
        ["--input-path", str(csv_path), "--limit", "abc"],
        ["--input-path", str(csv_path), "--rate", "-1"],
        ["--input-path", str(csv_path), "--rate", "nan"],
        ["--input-path", str(csv_path), "--rate", "inf"],
        ["--input-path", str(csv_path), "--seed", "not-an-int"],
        ["--input-path", str(csv_path), "--seed", "1.5"],
        ["--input-path", str(csv_path), "--bootstrap-servers", "localhost"],
        ["--input-path", str(csv_path), "--topic", "bad topic"],
    ]

    for extra_arguments in invalid_arguments:
        exit_code = replay_producer.main(
            [
                "--config",
                "unused.yaml",
                *extra_arguments,
                "--summary-path",
                str(tmp_path / "summary.json"),
            ]
        )
        assert exit_code == 2, extra_arguments

    captured = capsys.readouterr()
    assert producer_type.instances == []
    assert SECRET_PASSWORD not in captured.out + captured.err
    assert str(SENTINEL_FEATURE_VALUE) not in captured.out + captured.err


def test_cli_requires_local_input_when_configured_path_is_remote(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _install_config(
        monkeypatch,
        _app_config(
            tmp_path,
            raw_test_path="hdfs://cluster/data/give-me-some-credit/raw/cs-test.csv",
        ),
    )
    producer_type = _install_producer(monkeypatch)

    exit_code = replay_producer.main(
        [
            "--config",
            "unused.yaml",
            "--summary-path",
            str(tmp_path / "summary.json"),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert producer_type.instances == []
    assert "--input-path" in captured.err
    assert "local" in captured.err.lower()
    assert SECRET_PASSWORD not in captured.out + captured.err


def test_cli_missing_config_returns_2(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    exit_code = replay_producer.main(
        ["--config", str(tmp_path / "missing-config.yaml")]
    )

    captured = capsys.readouterr()
    assert exit_code == 2
    assert SECRET_PASSWORD not in captured.out + captured.err


@pytest.mark.parametrize("failure_stage", ["send", "ack"])
def test_cli_send_failure_returns_1(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    failure_stage: str,
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv")
    summary_path = tmp_path / "summary.json"
    _install_config(monkeypatch, _app_config(tmp_path, raw_test_path=csv_path.as_uri()))
    producer_type = _install_producer(monkeypatch, failure_stage=failure_stage)

    exit_code = replay_producer.main(
        [
            "--config",
            "unused.yaml",
            "--input-path",
            str(csv_path),
            "--summary-path",
            str(summary_path),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 1
    assert len(producer_type.instances) == 1
    producer = producer_type.instances[0]
    assert producer.kwargs == {
        "bootstrap_servers": "127.0.0.1:9092",
        "acks": "all",
        "linger_ms": 0,
        "retries": 3,
        "request_timeout_ms": 30000,
        "client_id": "credit-default-replay-producer",
    }
    assert producer.flush_calls == 1
    assert producer.close_calls == 1
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 1
    assert summary["interrupted"] is False
    assert SECRET_PASSWORD not in captured.out + captured.err
    assert str(SENTINEL_FEATURE_VALUE) not in captured.out + captured.err


def test_cli_returns_130_on_keyboard_interrupt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv")
    summary_path = tmp_path / "summary.json"
    _install_config(monkeypatch, _app_config(tmp_path, raw_test_path=csv_path.as_uri()))
    producer_type = _install_producer(monkeypatch, interrupt=True)

    exit_code = replay_producer.main(
        [
            "--config",
            "unused.yaml",
            "--input-path",
            str(csv_path),
            "--summary-path",
            str(summary_path),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 130
    assert len(producer_type.instances) == 1
    producer = producer_type.instances[0]
    assert producer.flush_calls == 1
    assert producer.close_calls == 1
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 0
    assert summary["failed"] == 0
    assert summary["interrupted"] is True
    assert SECRET_PASSWORD not in captured.out + captured.err
    assert str(SENTINEL_FEATURE_VALUE) not in captured.out + captured.err


def test_cli_success_writes_summary_without_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv")
    summary_path = tmp_path / "summary.json"
    _install_config(monkeypatch, _app_config(tmp_path, raw_test_path=csv_path.as_uri()))
    producer_type = _install_producer(monkeypatch)

    exit_code = replay_producer.main(
        [
            "--config",
            "unused.yaml",
            "--input-path",
            csv_path.as_uri(),
            "--bootstrap-servers",
            "127.0.0.1:19092",
            "--topic",
            "credit_applications_override",
            "--rate",
            "0",
            "--limit",
            "5",
            "--loop",
            "--seed",
            "20261215",
            "--summary-path",
            str(summary_path),
        ]
    )

    captured = capsys.readouterr()
    assert exit_code == 0
    assert len(producer_type.instances) == 1
    producer = producer_type.instances[0]
    assert producer.kwargs == {
        "bootstrap_servers": "127.0.0.1:19092",
        "acks": "all",
        "linger_ms": 0,
        "retries": 3,
        "request_timeout_ms": 30000,
        "client_id": "credit-default-replay-producer",
    }
    assert producer.flush_calls == 1
    assert producer.close_calls == 1
    assert len(producer.sent) == 5
    assert all(item["topic"] == "credit_applications_override" for item in producer.sent)
    assert producer.futures[0].ack_timeouts == [30.0]
    payloads = [
        json.loads(item["value"].decode("utf-8")) for item in producer.sent
    ]
    assert [payload["application_id"] for payload in payloads] == [
        "cs-test-1",
        "cs-test-2",
        "cs-test-1",
        "cs-test-2",
        "cs-test-1",
    ]
    assert [item["key"] for item in producer.sent] == [
        b"cs-test-1",
        b"cs-test-2",
        b"cs-test-1",
        b"cs-test-2",
        b"cs-test-1",
    ]

    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    assert summary["topic"] == "credit_applications_override"
    assert summary["bootstrap_servers"] == "127.0.0.1:19092"
    assert summary["attempted"] == 5
    assert summary["succeeded"] == 5
    assert summary["failed"] == 0
    assert summary["interrupted"] is False
    assert summary["loop"] is True
    assert summary["limit"] == 5
    assert summary["rate_per_second"] == 0.0
    assert summary["random_seed"] == 20261215
    assert summary["first_application_id"] == "cs-test-1"
    assert summary["last_application_id"] == "cs-test-1"

    assert str(summary_path) in captured.out
    assert "succeeded=5" in captured.out
    assert "failed=0" in captured.out
    assert "throughput_messages_per_second=" in captured.out
    assert SECRET_PASSWORD not in captured.out + captured.err
    assert str(SENTINEL_FEATURE_VALUE) not in captured.out + captured.err


def test_cli_uses_configured_local_input_and_default_summary_path(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    csv_path = _write_fixture(tmp_path / "cs-test.csv", row_count=1)
    _install_config(monkeypatch, _app_config(tmp_path, raw_test_path=csv_path.as_uri()))
    _install_producer(monkeypatch)

    exit_code = replay_producer.main(["--config", "unused.yaml"])

    default_summary = tmp_path / "data" / "replay" / "producer_summary.json"
    assert exit_code == 0
    assert default_summary.exists()
    summary = json.loads(default_summary.read_text(encoding="utf-8"))
    assert summary["attempted"] == 1
    assert summary["succeeded"] == 1
    assert summary["failed"] == 0
