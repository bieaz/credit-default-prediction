from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from credit_default.config import (
    AppConfig,
    KafkaConfig,
    ModelConfig,
    MySQLConfig,
    SplitConfig,
    StreamingConfig,
    WindowConfig,
)
from credit_default.window_aggregation import WindowBatchSummary
from jobs import window_app

SECRET_PASSWORD = "s6-cli-secret-password"
SPARK_APPLICATION_ID = "application-s6-test-0001"


def _app_config(
    tmp_path: Path,
    *,
    trigger_interval_seconds: int = 7,
    window_duration: str = "10 seconds",
    watermark_delay: str = "20 seconds",
) -> AppConfig:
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
            checkpoint_path="data/checkpoints/stream_predictions",
            trigger_interval_seconds=5,
            starting_offsets="latest",
        ),
        window=WindowConfig(
            checkpoint_path="data/checkpoints/from-config",
            trigger_interval_seconds=trigger_interval_seconds,
            starting_offsets="earliest",
            window_duration=window_duration,
            watermark_delay=watermark_delay,
        ),
    )


class _FakeSparkContext:
    applicationId = SPARK_APPLICATION_ID


class _FakeRuntimeConfig:
    def __init__(self) -> None:
        self.set_calls: list[tuple[str, str]] = []
        self.values: dict[str, str] = {}

    def set(self, key: str, value: str) -> None:
        self.set_calls.append((key, value))
        self.values[key] = value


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
                self.callback(self.batch_df, 11)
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
    def __init__(self, builder: "_FakeSparkBuilder") -> None:
        self._builder = builder
        self.output_modes: list[str] = []
        self.options: dict[str, str] = {}
        self.foreach_batch_callback: Any | None = None
        self.trigger_calls: list[dict[str, Any]] = []
        self.start_calls = 0
        self.queries: list[_FakeStreamingQuery] = []

    def outputMode(self, mode: str) -> "_FakeDataStreamWriter":
        self.output_modes.append(mode)
        return self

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
        self.loaded_stream: _FakeStreamingDataFrame | None = None

    def format(self, source: str) -> "_FakeDataStreamReader":
        self.format_calls.append(source)
        return self

    def option(self, key: str, value: str) -> "_FakeDataStreamReader":
        self.options[key] = value
        return self

    def load(self) -> _FakeStreamingDataFrame:
        self.load_calls += 1
        self._builder.writer = _FakeDataStreamWriter(self._builder)
        self.loaded_stream = _FakeStreamingDataFrame(self._builder.writer)
        return self.loaded_stream


class _FakeStreamsManager:
    def __init__(self) -> None:
        self.added_listeners: list[Any] = []
        self.active_listeners: list[Any] = []
        self.remove_calls: list[Any] = []

    def addListener(self, listener: Any) -> None:
        self.added_listeners.append(listener)
        self.active_listeners.append(listener)

    def removeListener(self, listener: Any) -> None:
        self.remove_calls.append(listener)
        if listener in self.active_listeners:
            self.active_listeners.remove(listener)


class _FakeSparkSession:
    builder: Any

    def __init__(self, builder: "_FakeSparkBuilder") -> None:
        self.sparkContext = _FakeSparkContext()
        self.conf = _FakeRuntimeConfig()
        self.readStream = _FakeDataStreamReader(builder)
        self.streams = _FakeStreamsManager()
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
    monkeypatch.setattr(window_app, "SparkSession", _FakeSparkSession)
    return builder


def _install_dependencies(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    execution_order: list[str],
    app_config: AppConfig | None = None,
) -> dict[str, Any]:
    config = app_config or _app_config(tmp_path)
    writer = object()
    captured: dict[str, Any] = {
        "config": config,
        "writer": writer,
        "config_calls": [],
        "decode_calls": [],
        "build_calls": [],
        "process_calls": [],
    }

    def fake_load_config(*args: Any, **kwargs: Any) -> AppConfig:
        config_path = kwargs.get("config_path", args[0] if args else None)
        captured["config_calls"].append(config_path)
        return config

    def fake_decode(kafka_df: Any) -> Any:
        execution_order.append("decode")
        captured["decode_calls"].append(kafka_df)
        return kafka_df

    def fake_build(
        decoded_df: Any,
        *,
        window_duration: str,
        watermark_delay: str,
    ) -> Any:
        execution_order.append("build_window")
        captured["build_calls"].append(
            {
                "decoded_df": decoded_df,
                "window_duration": window_duration,
                "watermark_delay": watermark_delay,
            }
        )
        return decoded_df

    def fake_process_window_batch(
        batch_df: Any,
        batch_id: int,
        *,
        mysql_config: MySQLConfig,
        write_mysql: Any,
    ) -> WindowBatchSummary:
        execution_order.append("process_batch")
        captured["process_calls"].append(
            {
                "batch_df": batch_df,
                "batch_id": batch_id,
                "mysql_config": mysql_config,
                "write_mysql": write_mysql,
            }
        )
        return WindowBatchSummary(
            batch_id=batch_id,
            window_count=3,
            mysql_inserted_count=2,
        )

    monkeypatch.setattr(window_app, "load_config", fake_load_config)
    monkeypatch.setattr(window_app, "decode_prediction_messages", fake_decode)
    monkeypatch.setattr(window_app, "build_window_aggregation", fake_build)
    monkeypatch.setattr(window_app, "process_window_batch", fake_process_window_batch)
    monkeypatch.setattr(window_app, "write_stream_window_metrics", writer)
    return captured


def test_main_once_configures_window_stream_and_runs_batch(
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

    exit_code = window_app.main(
        [
            "--config",
            "unused.yaml",
            "--checkpoint-path",
            str(checkpoint_path),
            "--starting-offsets",
            "latest",
            "--window-duration",
            "5 seconds",
            "--watermark-delay",
            "15 seconds",
            "--once",
        ]
    )

    output = capsys.readouterr()
    assert exit_code == 0
    assert builder.app_name == "s6-watermark-windows"
    assert builder.master_value == "local[2]"
    assert builder.created_session is not None
    session = builder.created_session
    assert session.conf.values == {
        "spark.sql.session.timeZone": "Asia/Shanghai"
    }
    assert session.conf.set_calls == [
        ("spark.sql.session.timeZone", "Asia/Shanghai")
    ]
    reader = session.readStream
    writer = builder.writer
    assert reader is not None
    assert writer is not None
    assert reader.format_calls == ["kafka"]
    assert reader.load_calls == 1
    assert reader.options == {
        "kafka.bootstrap.servers": "127.0.0.1:9092",
        "subscribe": "credit_predictions",
        "startingOffsets": "latest",
    }
    assert writer.output_modes == ["append"]
    assert writer.options == {"checkpointLocation": str(checkpoint_path)}
    assert writer.trigger_calls == [{"availableNow": True}]
    assert writer.start_calls == 1
    assert len(writer.queries) == 1
    query = writer.queries[0]
    assert query.await_calls == 1
    assert query.exception_calls == 1
    assert query.stop_calls == 0
    assert session.stop_calls == 1
    assert len(session.streams.added_listeners) == 1
    assert session.streams.active_listeners == []
    assert session.streams.remove_calls == session.streams.added_listeners

    assert captured["config_calls"] == ["unused.yaml"]
    assert captured["decode_calls"] == [reader.loaded_stream]
    assert len(captured["build_calls"]) == 1
    build_call = captured["build_calls"][0]
    assert build_call["decoded_df"] is reader.loaded_stream
    assert build_call["window_duration"] == "5 seconds"
    assert build_call["watermark_delay"] == "15 seconds"
    assert len(captured["process_calls"]) == 1
    process_call = captured["process_calls"][0]
    assert process_call["batch_df"] is builder.batch_df
    assert process_call["batch_id"] == 11
    assert process_call["mysql_config"] == captured["config"].mysql
    assert process_call["write_mysql"] is captured["writer"]
    assert execution_order == [
        "decode",
        "build_window",
        "stream_start",
        "process_batch",
    ]

    assert f"application_id={SPARK_APPLICATION_ID}" in output.out
    for field in (
        "batch_id=11",
        "window_count=3",
        "mysql_inserted_count=2",
        "stream_status=completed",
        "exit_code=0",
    ):
        assert field in output.out
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_uses_config_window_values_and_processing_time_trigger(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        execution_order=execution_order,
    )
    config = _app_config(
        tmp_path,
        trigger_interval_seconds=3,
        window_duration="8 seconds",
        watermark_delay="12 seconds",
    )
    captured = _install_dependencies(
        monkeypatch,
        tmp_path,
        execution_order=execution_order,
        app_config=config,
    )

    exit_code = window_app.main([])

    assert exit_code == 0
    assert builder.created_session is not None
    session = builder.created_session
    assert session.readStream.options == {
        "kafka.bootstrap.servers": "127.0.0.1:9092",
        "subscribe": "credit_predictions",
        "startingOffsets": "earliest",
    }
    assert builder.writer is not None
    assert builder.writer.options == {
        "checkpointLocation": "data/checkpoints/from-config"
    }
    assert builder.writer.trigger_calls == [{"processingTime": "3 seconds"}]
    assert captured["config_calls"] == ["configs/local.yaml"]
    assert captured["build_calls"][0]["window_duration"] == "8 seconds"
    assert captured["build_calls"][0]["watermark_delay"] == "12 seconds"


@pytest.mark.parametrize("checkpoint_kind", ["dotdot", "existing_file"])
def test_main_rejects_invalid_checkpoint_before_starting_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    checkpoint_kind: str,
) -> None:
    builder = _install_fake_spark(monkeypatch)
    config = _app_config(tmp_path)
    monkeypatch.setattr(window_app, "load_config", lambda **_: config)
    if checkpoint_kind == "existing_file":
        invalid_checkpoint = tmp_path / "not-a-directory"
        invalid_checkpoint.write_text("checkpoint file sentinel", encoding="utf-8")
        checkpoint_value = str(invalid_checkpoint)
    else:
        checkpoint_value = ".."

    exit_code = window_app.main(
        ["--checkpoint-path", checkpoint_value, "--once"]
    )

    output = capsys.readouterr()
    assert exit_code == 2
    assert builder.created_session is None
    assert "checkpoint" in output.err.lower()
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_missing_config_returns_2_before_starting_spark(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    builder = _install_fake_spark(monkeypatch)

    def raise_missing_config(**_: Any) -> AppConfig:
        raise FileNotFoundError("missing config")

    monkeypatch.setattr(window_app, "load_config", raise_missing_config)

    exit_code = window_app.main(["--config", "missing.yaml", "--once"])

    output = capsys.readouterr()
    assert exit_code == 2
    assert builder.created_session is None
    assert "error:" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


@pytest.mark.parametrize(
    ("option", "value"),
    [
        ("--window-duration", "0 seconds"),
        ("--window-duration", "5 fortnights"),
        ("--watermark-delay", "not-an-interval"),
    ],
)
def test_main_invalid_window_interval_returns_2_before_starting_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    option: str,
    value: str,
) -> None:
    builder = _install_fake_spark(monkeypatch)
    config = _app_config(tmp_path)
    monkeypatch.setattr(window_app, "load_config", lambda **_: config)

    exit_code = window_app.main([option, value, "--once"])

    assert exit_code == 2
    assert builder.created_session is None


def test_main_invalid_starting_offsets_exits_2_before_starting_spark(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    builder = _install_fake_spark(monkeypatch)

    with pytest.raises(SystemExit) as raised:
        window_app.main(["--starting-offsets", "middle"])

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
        execution_order=execution_order,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = window_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 1
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert builder.created_session.streams.active_listeners == []
    assert builder.writer is not None
    assert builder.writer.queries[0].stop_calls == 1
    assert "stream_status=failed" in output.err
    assert "exit_code=1" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


def test_main_keyboard_interrupt_returns_130_and_stops_resources(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    execution_order: list[str] = []
    builder = _install_fake_spark(
        monkeypatch,
        interrupt=True,
        run_callback=False,
        execution_order=execution_order,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = window_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 130
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert builder.created_session.streams.active_listeners == []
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
        execution_order=execution_order,
    )
    _install_dependencies(monkeypatch, tmp_path, execution_order=execution_order)

    exit_code = window_app.main(["--once"])

    output = capsys.readouterr()
    assert exit_code == 1
    assert builder.created_session is not None
    assert builder.created_session.stop_calls == 1
    assert "stream_status=failed" in output.err
    assert "exit_code=1" in output.err
    assert SECRET_PASSWORD not in output.out + output.err


def test_progress_listener_prints_input_and_state_operator_watermark_counts(
    capsys: pytest.CaptureFixture[str],
) -> None:
    listener = window_app._WindowProgressListener()
    event = SimpleNamespace(
        progress=SimpleNamespace(
            batchId=12,
            numInputRows=9,
            stateOperators=[
                SimpleNamespace(
                    operatorName="dedupe",
                    numRowsTotal=4,
                    numRowsDroppedByWatermark=2,
                ),
                SimpleNamespace(
                    operatorName="window",
                    numRowsTotal=5,
                    numRowsDroppedByWatermark=0,
                ),
            ],
        )
    )

    listener.onQueryProgress(event)

    output = capsys.readouterr().out
    assert output.strip() == (
        "window_progress batch_id=12 numInputRows=9 "
        "stateOperators=[dedupe:numRowsTotal=4:numRowsDroppedByWatermark=2;"
        "window:numRowsTotal=5:numRowsDroppedByWatermark=0]"
    )
