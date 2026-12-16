import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlparse

import pytest

from credit_default.config import SplitConfig, load_config, mysql_environ

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _write_config(path: Path, *, train_ratio: float = 0.70) -> Path:
    path.write_text(
        "\n".join(
            [
                "app_env: local",
                "spark:",
                "  master: local[2]",
                "paths:",
                "  raw_training: data/raw/give-me-some-credit/cs-training.csv",
                "  raw_test: data/raw/give-me-some-credit/cs-test.csv",
                "  cleaned_data: data/cleaned/applications",
                "  replay_data: data/replay",
                "split:",
                "  seed: 42",
                f"  train_ratio: {train_ratio}",
                "  validation_ratio: 0.15",
                "  test_ratio: 0.15",
            ]
        ),
        encoding="utf-8",
    )
    return path


def test_local_config_returns_file_uris_for_relative_paths():
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={},
    )

    assert config.app_env == "local"
    assert config.spark_master == "local[2]"
    assert config.split == SplitConfig(seed=42, train_ratio=0.70, validation_ratio=0.15, test_ratio=0.15)
    for value in (
        config.raw_training_path,
        config.raw_test_path,
        config.cleaned_data_path,
        config.replay_data_path,
    ):
        parsed = urlparse(value)
        assert parsed.scheme == "file"
        assert Path(parsed.path).is_absolute()


def test_yarn_config_preserves_hdfs_uris():
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "yarn.yaml",
        environ={},
    )

    assert config.spark_master == "yarn"
    assert config.raw_training_path == (
        "hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv"
    )
    assert config.raw_test_path == (
        "hdfs://localhost:9000/data/give-me-some-credit/raw/cs-test.csv"
    )


def test_environment_overrides_config_values(tmp_path):
    config_path = _write_config(tmp_path / "base.yaml")
    env_file = tmp_path / ".env"
    env_file.write_text(
        "SPARK_MASTER=local[1]\nSPLIT_SEED=1\n",
        encoding="utf-8",
    )

    config = load_config(
        env_file=env_file,
        config_path=config_path,
        environ={
            "APP_ENV": "test",
            "SPARK_MASTER": "local[4]",
            "RAW_TRAINING_PATH": "custom/training.csv",
            "SPLIT_SEED": "7",
            "TRAIN_RATIO": "0.80",
            "VALIDATION_RATIO": "0.10",
            "TEST_RATIO": "0.10",
        },
    )

    assert config.app_env == "test"
    assert config.spark_master == "local[4]"
    assert config.raw_training_path == (PROJECT_ROOT / "custom" / "training.csv").as_uri()
    assert config.split == SplitConfig(seed=7, train_ratio=0.80, validation_ratio=0.10, test_ratio=0.10)


def test_invalid_split_ratios_raise_value_error(tmp_path):
    config_path = _write_config(tmp_path / "invalid.yaml", train_ratio=0.60)

    with pytest.raises(ValueError):
        load_config(config_path=config_path, environ={})


def test_missing_config_file_raises_file_not_found(tmp_path):
    with pytest.raises(FileNotFoundError):
        load_config(config_path=tmp_path / "missing.yaml", environ={})


def test_mysql_config_defaults_and_password_is_hidden_from_repr():
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={"MYSQL_PASSWORD": "secret"},
    )

    assert config.mysql.host == "127.0.0.1"
    assert config.mysql.port == 3306
    assert config.mysql.database == "credit_default"
    assert config.mysql.user == "credit_user"
    assert config.mysql.password == "secret"
    assert "secret" not in repr(config.mysql)


def test_mysql_environ_only_keeps_mysql_keys():
    env = mysql_environ(
        {
            "SPARK_MASTER": "yarn",
            "MYSQL_HOST": "db",
            "MYSQL_PASSWORD": "secret",
        }
    )

    assert env == {"MYSQL_HOST": "db", "MYSQL_PASSWORD": "secret"}


def test_mysql_environment_overrides_yaml_values():
    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={
            "MYSQL_HOST": "mysql.example",
            "MYSQL_PORT": "3307",
            "MYSQL_DATABASE": "analytics",
            "MYSQL_USER": "eda_user",
            "MYSQL_PASSWORD": "secret",
        },
    )

    assert config.mysql.host == "mysql.example"
    assert config.mysql.port == 3307
    assert config.mysql.database == "analytics"
    assert config.mysql.user == "eda_user"
    assert config.mysql.password == "secret"


def test_mysql_environ_does_not_override_selected_config_master():
    env = mysql_environ(
        {
            "SPARK_MASTER": "yarn",
            "MYSQL_HOST": "db",
            "MYSQL_PASSWORD": "secret",
        }
    )

    config = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ=env,
    )

    assert config.spark_master == "local[2]"
    assert config.mysql.host == "db"


def test_config_without_mysql_section_uses_non_secret_defaults(tmp_path):
    config_path = _write_config(tmp_path / "no-mysql.yaml")

    config = load_config(config_path=config_path, environ={})

    assert config.mysql.host == "127.0.0.1"
    assert config.mysql.port == 3306
    assert config.mysql.database == "credit_default"
    assert config.mysql.user == "credit_user"
    assert config.mysql.password == ""


def test_project_root_can_be_overridden_for_zip_clients(tmp_path):
    env = os.environ.copy()
    env["CREDIT_DEFAULT_PROJECT_ROOT"] = str(tmp_path)
    env["PYTHONPATH"] = str(PROJECT_ROOT / "src")

    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from credit_default.config import PROJECT_ROOT; print(PROJECT_ROOT)",
        ],
        cwd=tmp_path,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )

    assert result.stdout.strip() == str(tmp_path.resolve())


def _write_model_config(path: Path, model_yaml: str) -> Path:
    base = _write_config(path).read_text(encoding="utf-8")
    path.write_text(f"{base}\nmodel:\n{model_yaml}", encoding="utf-8")
    return path


def test_model_config_defaults_keep_legacy_yaml_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy.yaml"),
        environ={},
    )

    assert config.model.model_version == "s3-v1"
    assert config.model.output_dir == PROJECT_ROOT / "models" / "best_pipeline_model"
    assert config.model.utilization_cap == pytest.approx(1.3836)
    assert config.model.debt_ratio_cap == pytest.approx(6178.0)
    assert config.model.validation_min_recall == pytest.approx(0.60)
    assert config.model.threshold_step == pytest.approx(0.01)
    assert config.model.lr_reg_param == pytest.approx(0.01)
    assert config.model.lr_max_iter == 100
    assert config.model.gbt_max_depth == 5
    assert config.model.gbt_max_iter == 50
    assert config.model.gbt_step_size == pytest.approx(0.1)
    assert config.model.seed == 42


def test_local_and_yarn_configs_load_explicit_model_section():
    local = load_config(
        config_path=PROJECT_ROOT / "configs" / "local.yaml",
        environ={},
    )
    yarn = load_config(
        config_path=PROJECT_ROOT / "configs" / "yarn.yaml",
        environ={},
    )

    assert local.model == yarn.model
    assert local.model.output_dir.is_absolute()


def test_model_config_relative_output_dir_resolves_under_project_root(tmp_path):
    config_path = _write_model_config(
        tmp_path / "relative.yaml",
        "  output_dir: custom/models/best\n",
    )

    config = load_config(config_path=config_path, environ={})

    assert config.model.output_dir == PROJECT_ROOT / "custom" / "models" / "best"
    assert config.model.output_dir.is_absolute()


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("utilization_cap", ".nan"),
        ("debt_ratio_cap", ".inf"),
        ("validation_min_recall", "-.inf"),
        ("threshold_step", ".nan"),
        ("lr_reg_param", ".inf"),
        ("gbt_step_size", ".nan"),
        ("utilization_cap", "0"),
        ("debt_ratio_cap", "-1.0"),
        ("validation_min_recall", "0"),
        ("validation_min_recall", "1"),
        ("threshold_step", "0"),
        ("threshold_step", "1.1"),
        ("lr_reg_param", "-0.1"),
        ("lr_max_iter", "0"),
        ("gbt_max_depth", "0"),
        ("gbt_max_iter", "-1"),
        ("gbt_step_size", "0"),
        ("gbt_step_size", "1.1"),
    ],
)
def test_invalid_model_config_raises_value_error(tmp_path, field_name, value):
    config_path = _write_model_config(
        tmp_path / f"invalid-{field_name}.yaml",
        f"  {field_name}: {value}\n",
    )

    with pytest.raises(ValueError):
        load_config(config_path=config_path, environ={})


from dataclasses import replace
from datetime import datetime, timedelta, timezone

from credit_default.config import (
    DashboardConfig,
    KafkaConfig,
    ReplayConfig,
    StreamingConfig,
    WindowConfig,
)


def _write_config_with_section(path: Path, section: str, body: str) -> Path:
    base = _write_config(path).read_text(encoding="utf-8")
    path.write_text(f"{base}\n{section}:\n{body}", encoding="utf-8")
    return path


def test_kafka_and_replay_config_defaults_are_backward_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy.yaml"),
        environ={},
    )
    assert config.kafka == KafkaConfig()
    assert config.replay == ReplayConfig()
    assert config.kafka.bootstrap_servers == "127.0.0.1:9092"
    assert config.kafka.raw_topic == "credit_applications"
    assert config.kafka.prediction_topic == "credit_predictions"
    assert config.kafka.smoke_topic == "credit_applications_smoke"
    assert config.kafka.partitions == 1
    assert config.kafka.replication_factor == 1
    assert config.replay.start_time == datetime.fromisoformat(
        "2026-12-13T10:00:00+08:00"
    )
    assert config.replay.event_interval_ms == 1000
    assert config.replay.late_event_probability == pytest.approx(0.05)
    assert config.replay.late_event_delay_seconds == 120
    assert config.replay.random_seed == 20261213
    assert config.replay.rate_per_second == pytest.approx(0.0)


def test_streaming_config_defaults_are_backward_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy.yaml"),
        environ={},
    )

    assert config.streaming == StreamingConfig()
    assert config.streaming.checkpoint_path == "data/checkpoints/stream_predictions"
    assert config.streaming.trigger_interval_seconds == 5
    assert config.streaming.starting_offsets == "earliest"


def test_kafka_env_overrides_yaml_topics():
    config = load_config(
        config_path="configs/local.yaml",
        environ={
            "KAFKA_BOOTSTRAP_SERVERS": "127.0.0.1:19092",
            "KAFKA_RAW_TOPIC": "override_raw",
            "KAFKA_PREDICTION_TOPIC": "override_predictions",
            "KAFKA_SMOKE_TOPIC": "override_smoke",
        },
    )
    assert config.kafka.bootstrap_servers == "127.0.0.1:19092"
    assert config.kafka.raw_topic == "override_raw"
    assert config.kafka.prediction_topic == "override_predictions"
    assert config.kafka.smoke_topic == "override_smoke"


def test_local_and_yarn_configs_load_identical_s4_sections():
    local = load_config(config_path="configs/local.yaml", environ={})
    yarn = load_config(config_path="configs/yarn.yaml", environ={})
    assert local.kafka == yarn.kafka
    assert local.replay == yarn.replay


def test_local_and_yarn_configs_load_identical_streaming_sections():
    local = load_config(config_path="configs/local.yaml", environ={})
    yarn = load_config(config_path="configs/yarn.yaml", environ={})

    assert local.streaming == yarn.streaming
    assert local.streaming == StreamingConfig()


def test_streaming_yaml_section_is_parsed_and_validated(tmp_path):
    path = _write_config_with_section(
        tmp_path / "streaming.yaml",
        "streaming",
        "  checkpoint_path: hdfs://localhost:9000/data/checkpoints/s5_custom\n"
        "  trigger_interval_seconds: 15\n"
        "  starting_offsets: latest\n",
    )

    config = load_config(config_path=path, environ={})

    assert config.streaming.checkpoint_path == (
        "hdfs://localhost:9000/data/checkpoints/s5_custom"
    )
    assert config.streaming.trigger_interval_seconds == 15
    assert config.streaming.starting_offsets == "latest"


def test_window_config_defaults_are_backward_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy-window.yaml"),
        environ={},
    )

    assert config.window == WindowConfig()
    assert config.window.checkpoint_path == "data/checkpoints/stream_windows"
    assert config.window.trigger_interval_seconds == 5
    assert config.window.starting_offsets == "earliest"
    assert config.window.window_duration == "10 seconds"
    assert config.window.watermark_delay == "20 seconds"


def test_local_and_yarn_configs_load_identical_window_sections():
    local = load_config(config_path="configs/local.yaml", environ={})
    yarn = load_config(config_path="configs/yarn.yaml", environ={})

    assert local.window == yarn.window
    assert local.window == WindowConfig()


def test_window_yaml_section_is_parsed_and_validated(tmp_path):
    path = _write_config_with_section(
        tmp_path / "window.yaml",
        "window",
        "  checkpoint_path: hdfs://localhost:9000/data/checkpoints/s6_custom\n"
        "  trigger_interval_seconds: 15\n"
        "  starting_offsets: latest\n"
        '  window_duration: "5 minutes"\n'
        '  watermark_delay: "45 seconds"\n',
    )

    config = load_config(config_path=path, environ={})

    assert config.window.checkpoint_path == (
        "hdfs://localhost:9000/data/checkpoints/s6_custom"
    )
    assert config.window.trigger_interval_seconds == 15
    assert config.window.starting_offsets == "latest"
    assert config.window.window_duration == "5 minutes"
    assert config.window.watermark_delay == "45 seconds"


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("checkpoint_path", ""),
        ("checkpoint_path", "   "),
        ("checkpoint_path", " data/checkpoints/s6"),
        ("checkpoint_path", "data/checkpoints/s6 "),
        ("checkpoint_path", "."),
        ("checkpoint_path", ".."),
        ("checkpoint_path", "data/../checkpoints/s6"),
        ("checkpoint_path", "data/checkpoints/\x00s6"),
        ("checkpoint_path", None),
        ("trigger_interval_seconds", 0),
        ("trigger_interval_seconds", -1),
        ("trigger_interval_seconds", True),
        ("trigger_interval_seconds", 1.5),
        ("trigger_interval_seconds", "5"),
        ("starting_offsets", ""),
        ("starting_offsets", "beginning"),
        ("starting_offsets", "Earliest"),
        ("starting_offsets", None),
        ("window_duration", ""),
        ("window_duration", "10"),
        ("window_duration", "0 seconds"),
        ("window_duration", "-1 seconds"),
        ("window_duration", "1.5 seconds"),
        ("window_duration", "1 second"),
        ("window_duration", "10 hours"),
        ("window_duration", "10 seconds "),
        ("window_duration", " 10 seconds"),
        ("window_duration", 10),
        ("window_duration", True),
        ("window_duration", None),
        ("watermark_delay", ""),
        ("watermark_delay", "20"),
        ("watermark_delay", "0 seconds"),
        ("watermark_delay", "-5 seconds"),
        ("watermark_delay", "2.5 minutes"),
        ("watermark_delay", "1 minute"),
        ("watermark_delay", "20 days"),
        ("watermark_delay", "20 seconds "),
        ("watermark_delay", 20),
        ("watermark_delay", False),
        ("watermark_delay", None),
    ],
)
def test_invalid_window_configuration_raises_value_error(field_name, value):
    with pytest.raises(ValueError):
        replace(WindowConfig(), **{field_name: value})


def test_invalid_window_yaml_types_raise_value_error(tmp_path):
    path = _write_config_with_section(
        tmp_path / "invalid-window.yaml",
        "window",
        "  checkpoint_path: data/checkpoints/s6\n"
        "  window_duration: true\n",
    )

    with pytest.raises(ValueError):
        load_config(config_path=path, environ={})


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("checkpoint_path", ""),
        ("checkpoint_path", "   "),
        ("checkpoint_path", " data/checkpoints/s5"),
        ("checkpoint_path", "data/checkpoints/s5 "),
        ("checkpoint_path", "."),
        ("checkpoint_path", ".."),
        ("checkpoint_path", "data/../checkpoints/s5"),
        ("checkpoint_path", "data/checkpoints/\x00s5"),
        ("checkpoint_path", None),
        ("trigger_interval_seconds", 0),
        ("trigger_interval_seconds", -1),
        ("trigger_interval_seconds", True),
        ("trigger_interval_seconds", 1.5),
        ("trigger_interval_seconds", "5"),
        ("starting_offsets", ""),
        ("starting_offsets", "beginning"),
        ("starting_offsets", "Earliest"),
        ("starting_offsets", None),
    ],
)
def test_invalid_streaming_configuration_raises_value_error(field_name, value):
    with pytest.raises(ValueError):
        replace(StreamingConfig(), **{field_name: value})


def test_invalid_streaming_yaml_types_raise_value_error(tmp_path):
    path = _write_config_with_section(
        tmp_path / "invalid-streaming.yaml",
        "streaming",
        "  checkpoint_path: data/checkpoints/s5\n"
        "  trigger_interval_seconds: true\n",
    )

    with pytest.raises(ValueError):
        load_config(config_path=path, environ={})


def test_s4_yaml_sections_are_parsed_and_validated(tmp_path):
    config_path = _write_config(tmp_path / "s4.yaml")
    base = config_path.read_text(encoding="utf-8")
    config_path.write_text(
        base
        + "\nkafka:\n"
        + "  bootstrap_servers: 127.0.0.1:19092,127.0.0.1:19093\n"
        + "  raw_topic: applications_raw\n"
        + "  prediction_topic: applications_predictions\n"
        + "  smoke_topic: applications_smoke\n"
        + "  partitions: 3\n"
        + "  replication_factor: 2\n"
        + "replay:\n"
        + '  start_time: "2026-12-15T09:30:00+08:00"\n'
        + "  event_interval_ms: 500\n"
        + "  late_event_probability: 0.25\n"
        + "  late_event_delay_seconds: 30\n"
        + "  random_seed: 7\n"
        + "  rate_per_second: 12.5\n",
        encoding="utf-8",
    )
    config = load_config(config_path=config_path, environ={})
    assert config.kafka.bootstrap_servers == "127.0.0.1:19092,127.0.0.1:19093"
    assert config.kafka.raw_topic == "applications_raw"
    assert config.kafka.prediction_topic == "applications_predictions"
    assert config.kafka.smoke_topic == "applications_smoke"
    assert config.kafka.partitions == 3
    assert config.kafka.replication_factor == 2
    assert config.replay.start_time == datetime.fromisoformat(
        "2026-12-15T09:30:00+08:00"
    )
    assert config.replay.event_interval_ms == 500
    assert config.replay.late_event_probability == pytest.approx(0.25)
    assert config.replay.late_event_delay_seconds == 30
    assert config.replay.random_seed == 7
    assert config.replay.rate_per_second == pytest.approx(12.5)


@pytest.mark.parametrize(
    "bootstrap_servers",
    [
        "",
        "localhost",
        "localhost:0",
        "localhost:65536",
        "http://localhost:9092",
        " localhost:9092",
        "localhost:9092 ",
        "localhost:9092,",
        "localhost:9092, 127.0.0.1:9093",
        "localhost:abc",
        "localhost:9092:extra",
        ":9092",
    ],
)
def test_invalid_kafka_bootstrap_servers_raise_value_error(bootstrap_servers):
    with pytest.raises(ValueError):
        KafkaConfig(bootstrap_servers=bootstrap_servers)


@pytest.mark.parametrize(
    "topic",
    ["", ".", "..", "bad topic", "bad/topic", "bad:topic", " topic", "topic "],
)
def test_invalid_kafka_topic_raises_value_error(topic):
    with pytest.raises(ValueError):
        KafkaConfig(raw_topic=topic)


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("raw_topic", "credit_predictions"),
        ("prediction_topic", "credit_applications"),
        ("smoke_topic", "credit_applications"),
    ],
)
def test_kafka_topics_must_be_distinct(field_name, value):
    with pytest.raises(ValueError):
        replace(KafkaConfig(), **{field_name: value})


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("partitions", 0),
        ("partitions", -1),
        ("partitions", True),
        ("partitions", 1.5),
        ("partitions", "1"),
        ("replication_factor", 0),
        ("replication_factor", -1),
        ("replication_factor", False),
        ("replication_factor", "1"),
    ],
)
def test_invalid_kafka_partition_settings_raise_value_error(field_name, value):
    with pytest.raises(ValueError):
        replace(KafkaConfig(), **{field_name: value})


@pytest.mark.parametrize(
    "start_time",
    [
        datetime(2026, 12, 13, 10, 0, 0),
        "2026-12-13T10:00:00+08:00",
        None,
    ],
)
def test_replay_start_time_requires_aware_datetime(start_time):
    with pytest.raises(ValueError):
        replace(ReplayConfig(), start_time=start_time)


def test_replay_start_time_yaml_must_be_aware_iso8601(tmp_path):
    path = _write_config_with_section(
        tmp_path / "naive.yaml",
        "replay",
        '  start_time: "2026-12-13T10:00:00"\n',
    )
    with pytest.raises(ValueError):
        load_config(config_path=path, environ={})


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("event_interval_ms", 0),
        ("event_interval_ms", -1),
        ("event_interval_ms", True),
        ("event_interval_ms", 1.5),
        ("event_interval_ms", "1000"),
        ("late_event_delay_seconds", -1),
        ("late_event_delay_seconds", True),
        ("late_event_delay_seconds", 1.5),
        ("late_event_delay_seconds", "120"),
        ("random_seed", True),
        ("random_seed", 1.0),
        ("random_seed", "42"),
        ("late_event_probability", -0.1),
        ("late_event_probability", 1.1),
        ("late_event_probability", float("nan")),
        ("late_event_probability", float("inf")),
        ("late_event_probability", True),
        ("late_event_probability", "0.5"),
        ("rate_per_second", -1.0),
        ("rate_per_second", float("nan")),
        ("rate_per_second", float("inf")),
        ("rate_per_second", True),
        ("rate_per_second", "0"),
    ],
)
def test_invalid_replay_configuration_raises_value_error(field_name, value):
    with pytest.raises(ValueError):
        replace(ReplayConfig(), **{field_name: value})


def test_invalid_kafka_yaml_types_raise_value_error(tmp_path):
    path = _write_config_with_section(
        tmp_path / "bad-kafka.yaml",
        "kafka",
        "  bootstrap_servers: 127.0.0.1:9092\n"
        "  partitions: true\n",
    )
    with pytest.raises(ValueError):
        load_config(config_path=path, environ={})


def test_env_override_causing_duplicate_topics_raises_value_error():
    with pytest.raises(ValueError):
        load_config(
            config_path="configs/local.yaml",
            environ={"KAFKA_RAW_TOPIC": "credit_predictions"},
        )


def test_dashboard_config_defaults_are_backward_compatible(tmp_path):
    config = load_config(
        config_path=_write_config(tmp_path / "legacy-dashboard.yaml"),
        environ={},
    )

    assert config.dashboard == DashboardConfig()
    assert config.dashboard.host == "127.0.0.1"
    assert config.dashboard.port == 8050
    assert config.dashboard.poll_interval_ms == 2000
    assert config.dashboard.recent_predictions_limit == 10
    assert config.dashboard.recent_windows_limit == 12


def test_local_and_yarn_configs_load_identical_dashboard_sections():
    local = load_config(config_path="configs/local.yaml", environ={})
    yarn = load_config(config_path="configs/yarn.yaml", environ={})

    assert local.dashboard == yarn.dashboard
    assert local.dashboard == DashboardConfig()


def test_dashboard_yaml_section_is_parsed_and_validated(tmp_path):
    path = _write_config_with_section(
        tmp_path / "dashboard.yaml",
        "dashboard",
        "  host: 0.0.0.0\n"
        "  port: 18050\n"
        "  poll_interval_ms: 5000\n"
        "  recent_predictions_limit: 25\n"
        "  recent_windows_limit: 40\n",
    )

    config = load_config(config_path=path, environ={})

    assert config.dashboard.host == "0.0.0.0"
    assert config.dashboard.port == 18050
    assert config.dashboard.poll_interval_ms == 5000
    assert config.dashboard.recent_predictions_limit == 25
    assert config.dashboard.recent_windows_limit == 40


@pytest.mark.parametrize(
    ("field_name", "value"),
    [
        ("host", ""),
        ("host", "   "),
        ("host", " localhost"),
        ("host", "localhost "),
        ("host", "bad\x00host"),
        ("host", None),
        ("port", 0),
        ("port", 65536),
        ("port", True),
        ("port", 1.5),
        ("port", "8050"),
        ("port", None),
        ("poll_interval_ms", 499),
        ("poll_interval_ms", 60001),
        ("poll_interval_ms", True),
        ("poll_interval_ms", 2.5),
        ("poll_interval_ms", "2000"),
        ("recent_predictions_limit", 0),
        ("recent_predictions_limit", 101),
        ("recent_predictions_limit", True),
        ("recent_predictions_limit", "10"),
        ("recent_windows_limit", 0),
        ("recent_windows_limit", 101),
        ("recent_windows_limit", False),
        ("recent_windows_limit", "12"),
    ],
)
def test_invalid_dashboard_configuration_raises_value_error(field_name, value):
    with pytest.raises(ValueError):
        replace(DashboardConfig(), **{field_name: value})


def test_invalid_dashboard_yaml_types_raise_value_error(tmp_path):
    path = _write_config_with_section(
        tmp_path / "invalid-dashboard.yaml",
        "dashboard",
        "  port: '8050'\n",
    )

    with pytest.raises(ValueError):
        load_config(config_path=path, environ={})
