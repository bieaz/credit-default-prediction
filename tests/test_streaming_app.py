from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from credit_default.config import (
    AppConfig,
    KafkaConfig,
    ModelConfig,
    MySQLConfig,
    SplitConfig,
    StreamingConfig,
)
from credit_default.streaming_io import BatchSummary
from jobs import streaming_app

SECRET_PASSWORD = "s5-cli-secret-password"
SENTINEL_FEATURE_VALUE = 987654.321
SPARK_APPLICATION_ID = "application-test-0001"
PREDICTION_TIME = "2026-12-15T10:00:00.000+08:00"


def _app_config(tmp_path: Path, *, trigger_interval_seconds: int = 7) -> AppConfig:
    return AppConfig(
        app_env="test",
        project_root=tmp_path,
        spark_master="local[2]",
        raw_training_path=(tmp_path / "missing-training.csv").as_uri(),
        raw_test_path=(tmp_path / "missing-test.csv").as_uri(),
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
            bootstrap_servers="127.0.0.1:9092",
            raw_topic="credit_applications",
            prediction_topic="credit_predictions",
            smoke_topic="credit_applications_smoke",
            partitions=1,
            replication_factor=1,
        ),
        streaming=StreamingConfig(
            checkpoint_path="data/checkpoints/from-config",
            trigger_interval_seconds=trigger_interval_seconds,
            starting_offsets="earliest",
        ),
    )


class _FakeSparkContext:
    applicationId = SPARK_APPLICATION_ID


class _FakeStreamingQuery:
    def __init__(
        self,
        *,
        callback: Any | None,
        batch_df: Any | None,
        error: BaseException | None,
        interrupt: bool,
        query_exception: BaseException | None,
    ) -> None:
        self.callback = callback
        self.batch_df = batch_df
        self.error = error
        self.interrupt = interrupt
        self.query_exception = query_exception
        self.isActive = True
        self.await_calls = 0
        self.exception_calls = 0
        self.stop_calls = 0

    def awaitTermination(self) -> None:
        self.await_calls += 1
        if self.callback is not None and self.batch_df is not None:
            try:
                self.callback(self.batch_df, 7)
            except BaseException:
                self.isActive = False
                raise
        if self.interrupt:
            raise KeyboardInterrupt
        if self.error is not None:
            raise self.error
        self.isActive = False

    def exception(self) -> BaseException | None:
        self.exception_calls += 1
        return self.query_exception

    def stop(self) -> None:
        self.stop_calls += 1
        self.isActive = False


class _FakeDataStreamWriter:
    def __init__(
        self,
        builder: "_FakeSparkBuilder",
    ) -> None:
        self._builder = builder
        self.options: dict[str, str] = {}
        self.foreach_batch_callback: Any | None = None
        self.trigger_calls: list[dict[str, Any]] = []
        self.start_calls = 0
        self.queries: list[_FakeStreamingQuery] = []

    def foreachBatch(self, callback: Any) -> "_FakeDataStreamWriter":
        self.foreach_batch_callback = callback
        return self

    def option(self, key: str, value: str) -> "_FakeDataStreamWriter":
        self.options[key] = value
        return self

    def trigger(self, **kwargs: Any) -> "_FakeDataStreamWriter":
        self.trigger_calls.append(kwargs)
        return self

    def start(self) -> _FakeStreamingQuery:
        self.start_calls += 1
        self._builder.execution_order.append("stream_start")
        query = _FakeStreamingQuery(
            callback=self.foreach_batch_callback if self._builder.run_callback else None,
            batch_df=self._builder.batch_df,
            error=self._builder.query_error,
            interrupt=self._builder.interrupt,
            query_exception=self._builder.query_exception,
        )
        self.queries.append(query)
        return query


class _FakeStreamingDataFrame:
    def __init__(self, writer: _FakeDataStreamWriter) -> None:
        self.writeStream = writer


class _FakeDataStreamReader:
    def __init__(self, builder: "_FakeSparkBuilder") -> None:
        self._builder = builder
        self.format_calls: list[str] = []
        self.options: dict[str, str] = {}
        self.load_calls = 0

    def format(self, source: str) -> "_FakeDataStreamReader":
        self.format_calls.append(source)
        return self

    def option(self, key: str, value: str) -> "_FakeDataStreamReader":
        self.options[key] = value
        return self

    def load(self) -> _FakeStreamingDataFrame:
        self.load_calls += 1
        writer = _FakeDataStreamWriter(self._builder)
        self._builder.writer = writer
        return _FakeStreamingDataFrame(writer)


class _FakeSparkSession:
    builder: Any

    def __init__(self, builder: "_FakeSparkBuilder") -> None:
        self.sparkContext = _FakeSparkContext()
        self.readStream = _FakeDataStreamReader(builder)
        self.stop_calls = 0

    def stop(self) -> None:
        self.stop_calls += 1


class _FakeSparkBuilder:
    def __init__(
        self,
        *,
        query_error: BaseException | None = None,
        interrupt: bool = False,
        query_exception: BaseException | None = None,
        run_callback: bool = True,
        execution_order: list[str] | None = None,
    ) -> None:
        self.query_error = query_error
        self.interrupt = interrupt
        self.query_exception = query_exception
        self.run_callback = run_callback
        self.batch_df = object()
        self.app_name: str | None = None
        self.master_value: str | None = None
        self.created_session: _FakeSparkSession | None = None
        self.writer: _FakeDataStreamWriter | None = None
        self.execution_order = execution_order if execution_order is not None else []

    def appName(self, app_name: str) -> "_FakeSparkBuilder":
        self.app_name = app_name
        return self

    def master(self, master: str) -> "_FakeSparkBuilder":
        self.master_value = master
        return self

    def getOrCreate(self) -> _FakeSparkSession:
        self.created_session = _FakeSparkSession(self)
        return self.created_session


def _install_fake_spark(
    monkeypatch: pytest.MonkeyPatch,
    *,
    query_error: BaseException | None = None,
    interrupt: bool = False,
    query_exception: BaseException | None = None,
    run_callback: bool = True,
    execution_order: list[str] | None = None,
) -> _FakeSparkBuilder:
    builder = _FakeSparkBuilder(
        query_error=query_error,
        interrupt=interrupt,
        query_exception=query_exception,
        run_callback=run_callback,
        execution_order=execution_order,
    )
    _FakeSparkSession.builder = builder
    monkeypatch.setattr(streaming_app, "SparkSession", _FakeSparkSession)
    return builder


def _install_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    execution_order: list[str],
    trigger_interval_seconds: int = 7,
) -> dict[str, Any]:
    config = _app_config(
        tmp_path,
        trigger_interval_seconds=trigger_interval_seconds,
    )
    model = object()
    write_mysql = object()
    publish_predictions = object()
    batch_df = object()
    captured: dict[str, Any] = {
        "config": config,
        "model": model,
        "write_mysql": write_mysql,
        "publish_predictions": publish_predictions,
        "batch_df": batch_df,
        "config_calls": [],
        "model_calls": [],
        "process_calls": [],
    }

    def fake_load_config(*args: Any, **kwargs: Any) -> AppConfig:
        config_path = kwargs.get("config_path", args[0] if args else None)
        captured["config_calls"].append(config_path)
        return config

    def fake_load_model(
        model_dir: Path,
        expected_model_version: str | None = None,
    ) -> object:
        execution_order.append("load_model")
        captured["model_calls"].append((model_dir, expected_model_version))
        return model

    def fake_process_micro_batch(
        batch_df: Any,
        batch_id: int,
        *,
        model: Any,
        config: AppConfig,
        write_mysql: Any,
        publish_predictions: Any,
    ) -> BatchSummary:
        execution_order.append("process_batch")
        captured["process_calls"].append(
            {
                "batch_df": batch_df,
                "batch_id": batch_id,
                "model": model,
                "config": config,
                "write_mysql": write_mysql,
                "publish_predictions": publish_predictions,
            }
        )
        return BatchSummary(
            batch_id=batch_id,
            input_count=4,
            valid_count=3,
            invalid_count=1,
            mysql_inserted_count=2,
            kafka_published_count=3,
            prediction_time=PREDICTION_TIME,
        )

    monkeypatch.setattr(streaming_app, "load_config", fake_load_config)
    monkeypatch.setattr(streaming_app, "load_prediction_model", fake_load_model)
    monkeypatch.setattr(streaming_app, "process_micro_batch", fake_process_micro_batch)
    monkeypatch.setattr(streaming_app, "write_stream_predictions", write_mysql)
    monkeypatch.setattr(
        streaming_app,
        "publish_prediction_messages",
        publish_predictions,
    )
    return captured


def test_main_once_configures_stream_and_runs_micro_batch(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        execution_order=execution_order,
    )
    captured = _install_dependencies(
        monkeypatch,
        tmp_path,
        execution_order=execution_order,
    )
    checkpoint_path = tmp_path / "checkpoint-once"

    exit_code = streaming_app.main(
        [
            "--config",
            "unused.yaml",
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "latest",
            "--once",
        ]
    )

    output = capsys.readouterr()
    assert exit_code == 0
    assert builder.app_name == "s5-online-inference"
    assert builder.master_value == "local[2]"
    assert builder.created_session is not None
    session = builder.created_session
    reader = session.readStream
    writer = builder.writer
    assert reader is not None
    assert writer is not None
    assert reader.format_calls == ["kafka"]
    assert reader.load_calls == 1
    assert reader.options == {
        "kafka.bootstrap.servers": "127.0.0.1:9092",
        "subscribe": "credit_applications",
        "startingOffsets": "latest",
    }
    assert writer.options == {"checkpointLocation": str(checkpoint_path)}
    assert writer.foreach_batch_callback is not None
    assert writer.trigger_calls == [{"availableNow": True}]
    assert writer.start_calls == 1
    assert len(writer.queries) == 1
    query = writer.queries[0]
    assert query.await_calls == 1
    assert query.exception_calls == 1
    assert session.stop_calls == 1

    assert captured["config_calls"] == ["unused.yaml"]
    assert captured["model_calls"] == [
        (captured["config"].model.output_dir, captured["config"].model.model_version)
    ]
    assert len(captured["process_calls"]) == 1
    process_call = captured["process_calls"][0]
    assert process_call["batch_df"] is builder.batch_df
    assert process_call["batch_id"] == 7
    assert process_call["model"] is captured["model"]
    assert process_call["config"] is captured["config"]
    assert process_call["write_mysql"] is captured["write_mysql"]
    assert process_call["publish_predictions"] is captured["publish_predictions"]
    assert execution_order == ["load_model", "stream_start", "process_batch"]

    assert f"application_id={SPARK_APPLICATION_ID}" in output.out
    for field in (
        "batch_id=7",
        "input_count=4",
        "valid_count=3",
        "invalid_count=1",
        "mysql_inserted_count=2",
        "kafka_published_count=3",
        f"prediction_time={PREDICTION_TIME}",
    ):
        assert field in output.out
    assert "stream_status=completed" in output.out
    assert "exit_code=0" in output.out
    assert SECRET_PASSWORD not in output.out + output.err
    assert str(SENTINEL_FEATURE_VALUE) not in output.out + output.err


def test_main_uses_default_config_path_and_processing_time_trigger(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(monkeypatch)
    captured = _install_dependencies(
        monkeypatch,
        tmp_path,
        execution_order=execution_order,
        trigger_interval_seconds=7,
    )

    exit_code = streaming_app.main([])

    assert exit_code == 0
    assert captured["config_calls"] == ["configs/local.yaml"]
    assert builder.writer is not None
    assert builder.created_session is not None
    assert builder.created_session.readStream.options == {
        "kafka.bootstrap.servers": "127.0.0.1:9092",
        "subscribe": "credit_applications",
        "startingOffsets": "earliest",
    }
    assert builder.writer.options == {
        "checkpointLocation": "data/checkpoints/from-config"
    }
    assert builder.writer.trigger_calls == [{"processingTime": "7 seconds"}]


@pytest.mark.parametrize("checkpoint_kind", ["dotdot", "existing_file"])
def test_main_rejects_invalid_checkpoint_before_starting_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    checkpoint_kind: str,
) -> None:
    builder = _install_fake_spark(monkeypatch)
    execution_order: list[str] = []
    captured = _install_dependencies(
        monkeypatch,
        tmp_path,
        execution_order=execution_order,
    )
    if checkpoint_kind == "existing_file":
        invalid_checkpoint = tmp_path / "not-a-directory"
        invalid_checkpoint.write_text("checkpoint file sentinel", encoding="utf-8")
        checkpoint_value = str(invalid_checkpoint)
    else:
        checkpoint_value = ".."

    exit_code = streaming_app.main(
        ["--checkpoint-path", checkpoint_value, "--once"]
    )

    output = capsys.readouterr()
    assert exit_code == 2
    assert builder.created_session is None
    assert captured["model_calls"] == []
    assert "checkpoint" in output.err.lower()
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_missing_config_returns_2_before_starting_spark(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    builder = _install_fake_spark(monkeypatch)

    def raise_missing_config(**_: Any) -> AppConfig:
        raise FileNotFoundError("missing config")

    monkeypatch.setattr(streaming_app, "load_config", raise_missing_config)

    exit_code = streaming_app.main(["--config", "missing.yaml", "--once"])

    output = capsys.readouterr()
    assert exit_code == 2
    assert builder.created_session is None
    assert "error:" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_invalid_starting_offsets_exits_2_before_starting_spark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    builder = _install_fake_spark(monkeypatch)

    with pytest.raises(SystemExit) as raised:
        streaming_app.main(["--starting-offsets", "middle"])

    assert raised.value.code == 2
    assert builder.created_session is None


def test_main_runtime_failure_returns_1_stops_resources_and_redacts_password(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        query_error=RuntimeError(f"batch failed with secret {SECRET_PASSWORD}"),
        run_callback=False,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = streaming_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 1
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert builder.writer is not None
    assert builder.writer.queries[0].stop_calls == 1
    assert "stream_status=failed" in output.err
    assert "exit_code=1" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_keyboard_interrupt_returns_130_and_stops_query_and_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        interrupt=True,
        run_callback=False,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = streaming_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 130
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert builder.writer is not None
    assert builder.writer.queries[0].stop_calls == 1
    assert "stream_status=interrupted" in output.err
    assert "exit_code=130" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_query_exception_returns_1_and_stops_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        query_exception=RuntimeError("streaming query terminated with error"),
        run_callback=False,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = streaming_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 1
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert "stream_status=failed" in output.err
    assert SECRET_PASSWORD not in output.out + output.err
