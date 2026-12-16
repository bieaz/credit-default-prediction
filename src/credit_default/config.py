"""Application configuration loaded from YAML, dotenv, and environment values."""

from __future__ import annotations

import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

import yaml


def _resolve_project_root() -> Path:
    override = os.environ.get("CREDIT_DEFAULT_PROJECT_ROOT")
    if override:
        return Path(override).expanduser().resolve()
    return Path(__file__).resolve().parents[2]


PROJECT_ROOT = _resolve_project_root()

MYSQL_ENV_KEYS = (
    "MYSQL_HOST",
    "MYSQL_PORT",
    "MYSQL_DATABASE",
    "MYSQL_USER",
    "MYSQL_PASSWORD",
)

_TOPIC_PATTERN = re.compile(r"[A-Za-z0-9._-]+")
_SPARK_INTERVAL_PATTERN = re.compile(r"[1-9][0-9]* (?:seconds|minutes)")
_DEFAULT_REPLAY_START_TIME = "2026-12-13T10:00:00+08:00"


def _default_replay_start_time() -> datetime:
    return datetime.fromisoformat(_DEFAULT_REPLAY_START_TIME)


@dataclass(frozen=True)
class SplitConfig:
    seed: int
    train_ratio: float
    validation_ratio: float
    test_ratio: float


@dataclass(frozen=True)
class MySQLConfig:
    host: str
    port: int
    database: str
    user: str
    password: str = field(repr=False)


@dataclass(frozen=True)
class ModelConfig:
    model_version: str
    output_dir: Path
    utilization_cap: float
    debt_ratio_cap: float
    validation_min_recall: float
    threshold_step: float
    lr_reg_param: float
    lr_max_iter: int
    gbt_max_depth: int
    gbt_max_iter: int
    gbt_step_size: float
    seed: int


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = "127.0.0.1:9092"
    raw_topic: str = "credit_applications"
    prediction_topic: str = "credit_predictions"
    smoke_topic: str = "credit_applications_smoke"
    partitions: int = 1
    replication_factor: int = 1

    def __post_init__(self) -> None:
        _validate_bootstrap_servers(self.bootstrap_servers)
        for field_name, value in (
            ("raw_topic", self.raw_topic),
            ("prediction_topic", self.prediction_topic),
            ("smoke_topic", self.smoke_topic),
        ):
            _validate_topic(value, field_name)
        topics = [self.raw_topic, self.prediction_topic, self.smoke_topic]
        if len(set(topics)) != len(topics):
            raise ValueError("kafka topics must be distinct")
        _validate_non_bool_int(self.partitions, "kafka.partitions", minimum=1)
        _validate_non_bool_int(
            self.replication_factor,
            "kafka.replication_factor",
            minimum=1,
        )


@dataclass(frozen=True)
class ReplayConfig:
    start_time: datetime = field(default_factory=_default_replay_start_time)
    event_interval_ms: int = 1000
    late_event_probability: float = 0.05
    late_event_delay_seconds: int = 120
    random_seed: int = 20261213
    rate_per_second: float = 0.0

    def __post_init__(self) -> None:
        _validate_aware_datetime(self.start_time, "replay.start_time")
        _validate_non_bool_int(
            self.event_interval_ms,
            "replay.event_interval_ms",
            minimum=1,
        )
        _validate_non_bool_int(
            self.late_event_delay_seconds,
            "replay.late_event_delay_seconds",
            minimum=0,
        )
        _validate_non_bool_int(self.random_seed, "replay.random_seed")
        probability = _validate_finite_float(
            self.late_event_probability,
            "replay.late_event_probability",
        )
        if not 0.0 <= probability <= 1.0:
            raise ValueError("replay.late_event_probability must be between 0 and 1")
        rate = _validate_finite_float(self.rate_per_second, "replay.rate_per_second")
        if rate < 0.0:
            raise ValueError("replay.rate_per_second must be non-negative")
        object.__setattr__(self, "late_event_probability", probability)
        object.__setattr__(self, "rate_per_second", rate)


@dataclass(frozen=True)
class StreamingConfig:
    checkpoint_path: str = "data/checkpoints/stream_predictions"
    trigger_interval_seconds: int = 5
    starting_offsets: str = "earliest"

    def __post_init__(self) -> None:
        _validate_streaming_checkpoint_path(self.checkpoint_path)
        _validate_non_bool_int(
            self.trigger_interval_seconds,
            "streaming.trigger_interval_seconds",
            minimum=1,
        )
        if self.starting_offsets not in {"earliest", "latest"}:
            raise ValueError("streaming.starting_offsets must be earliest or latest")


@dataclass(frozen=True)
class WindowConfig:
    checkpoint_path: str = "data/checkpoints/stream_windows"
    trigger_interval_seconds: int = 5
    starting_offsets: str = "earliest"
    window_duration: str = "10 seconds"
    watermark_delay: str = "20 seconds"

    def __post_init__(self) -> None:
        _validate_checkpoint_path(self.checkpoint_path, "window.checkpoint_path")
        _validate_non_bool_int(
            self.trigger_interval_seconds,
            "window.trigger_interval_seconds",
            minimum=1,
        )
        if self.starting_offsets not in {"earliest", "latest"}:
            raise ValueError(
                "window.starting_offsets must be earliest or latest"
            )
        _validate_spark_interval(self.window_duration, "window.window_duration")
        _validate_spark_interval(self.watermark_delay, "window.watermark_delay")


@dataclass(frozen=True)
class DashboardConfig:
    host: str = "127.0.0.1"
    port: int = 8050
    poll_interval_ms: int = 2000
    recent_predictions_limit: int = 10
    recent_windows_limit: int = 12

    def __post_init__(self) -> None:
        if (
            not isinstance(self.host, str)
            or not self.host
            or self.host != self.host.strip()
            or "\x00" in self.host
        ):
            raise ValueError(
                "dashboard.host must be a non-empty string without surrounding whitespace"
            )
        _validate_non_bool_int(self.port, "dashboard.port", minimum=1)
        if self.port > 65535:
            raise ValueError("dashboard.port must be at most 65535")
        _validate_non_bool_int(
            self.poll_interval_ms,
            "dashboard.poll_interval_ms",
            minimum=500,
        )
        if self.poll_interval_ms > 60000:
            raise ValueError("dashboard.poll_interval_ms must be at most 60000")
        _validate_non_bool_int(
            self.recent_predictions_limit,
            "dashboard.recent_predictions_limit",
            minimum=1,
        )
        if self.recent_predictions_limit > 100:
            raise ValueError(
                "dashboard.recent_predictions_limit must be at most 100"
            )
        _validate_non_bool_int(
            self.recent_windows_limit,
            "dashboard.recent_windows_limit",
            minimum=1,
        )
        if self.recent_windows_limit > 100:
            raise ValueError("dashboard.recent_windows_limit must be at most 100")


@dataclass(frozen=True)
class AppConfig:
    app_env: str
    project_root: Path
    spark_master: str
    raw_training_path: str
    raw_test_path: str
    cleaned_data_path: str
    replay_data_path: str
    split: SplitConfig
    mysql: MySQLConfig
    model: ModelConfig
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    replay: ReplayConfig = field(default_factory=ReplayConfig)
    streaming: StreamingConfig = field(default_factory=StreamingConfig)
    window: WindowConfig = field(default_factory=WindowConfig)
    dashboard: DashboardConfig = field(default_factory=DashboardConfig)


def mysql_environ(environ: Mapping[str, str]) -> dict[str, str]:
    """Extract only MySQL keys so unrelated shell values cannot alter YAML."""
    return {key: environ[key] for key in MYSQL_ENV_KEYS if key in environ}


def _validate_bootstrap_servers(value: object) -> None:
    if not isinstance(value, str) or not value:
        raise ValueError("kafka.bootstrap_servers must be a non-empty host:port list")
    for entry in value.split(","):
        if not entry or entry != entry.strip() or any(ch.isspace() for ch in entry):
            raise ValueError("kafka.bootstrap_servers contains an invalid entry")
        if entry.count(":") != 1:
            raise ValueError("kafka.bootstrap_servers entries must be host:port")
        host, port_text = entry.split(":", 1)
        if not host or any(ch in host for ch in "/?#"):
            raise ValueError("kafka.bootstrap_servers contains an invalid host")
        if re.fullmatch(r"[0-9]+", port_text) is None:
            raise ValueError("kafka.bootstrap_servers contains an invalid port")
        port = int(port_text)
        if not 1 <= port <= 65535:
            raise ValueError("kafka.bootstrap_servers port must be between 1 and 65535")


def _validate_topic(value: object, field_name: str) -> None:
    if (
        not isinstance(value, str)
        or not value
        or value in {".", ".."}
        or _TOPIC_PATTERN.fullmatch(value) is None
    ):
        raise ValueError(f"kafka.{field_name} is not a valid Kafka topic")


def _validate_non_bool_int(
    value: object,
    field_name: str,
    *,
    minimum: int | None = None,
) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{field_name} must be an integer")
    if minimum is not None and value < minimum:
        raise ValueError(f"{field_name} must be at least {minimum}")
    return value


def _validate_checkpoint_path(value: object, field_name: str) -> str:
    if (
        not isinstance(value, str)
        or not value
        or value != value.strip()
        or "\x00" in value
    ):
        raise ValueError(f"{field_name} must be a non-empty path or URI")
    parsed = urlparse(value)
    path_text = parsed.path if parsed.scheme else value
    if path_text in {".", ".."} or any(
        part in {".", ".."} for part in Path(path_text).parts
    ):
        raise ValueError(f"{field_name} must not contain . or .. segments")
    return value


def _validate_streaming_checkpoint_path(value: object) -> str:
    return _validate_checkpoint_path(value, "streaming.checkpoint_path")


def _validate_spark_interval(value: object, field_name: str) -> str:
    if not isinstance(value, str) or _SPARK_INTERVAL_PATTERN.fullmatch(value) is None:
        raise ValueError(
            f"{field_name} must be a positive integer followed by seconds or minutes"
        )
    return value


def _validate_aware_datetime(value: object, field_name: str) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError(f"{field_name} must be a timezone-aware datetime")
    try:
        offset = value.utcoffset()
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{field_name} must be a valid timezone-aware datetime") from exc
    if value.tzinfo is None or offset is None:
        raise ValueError(f"{field_name} must be a timezone-aware datetime")
    return value


def _validate_finite_float(value: object, field_name: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{field_name} must be a finite number")
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"{field_name} must be finite")
    return result


def _read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line.removeprefix("export ").strip()
        key, separator, value = line.partition("=")
        if not separator or not key.strip():
            continue
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
            value = value[1:-1]
        values[key.strip()] = value
    return values


def _resolve_config_path(config_path: str | Path | None, app_env: str) -> Path:
    if config_path is None:
        return PROJECT_ROOT / "configs" / f"{app_env}.yaml"
    path = Path(config_path)
    return path if path.is_absolute() else PROJECT_ROOT / path


def _as_resource_uri(value: object) -> str:
    resource = str(value)
    if urlparse(resource).scheme:
        return resource
    path = Path(resource)
    if not path.is_absolute():
        path = PROJECT_ROOT / path
    return path.resolve().as_uri()


def _finite_float(value: object, field_name: str) -> float:
    result = float(value)
    if not math.isfinite(result):
        raise ValueError(f"model.{field_name} must be finite")
    return result


def _positive_int(value: object, field_name: str) -> int:
    result = int(value)
    if result <= 0:
        raise ValueError(f"model.{field_name} must be positive")
    return result


def _load_model_config(raw_model: Mapping[str, object]) -> ModelConfig:
    output_dir_raw = str(raw_model.get("output_dir", "models/best_pipeline_model"))
    output_dir = Path(output_dir_raw).expanduser()
    if not output_dir.is_absolute():
        output_dir = PROJECT_ROOT / output_dir
    model = ModelConfig(
        model_version=str(raw_model.get("model_version", "s3-v1")),
        output_dir=output_dir.resolve(),
        utilization_cap=_finite_float(
            raw_model.get("utilization_cap", 1.3836), "utilization_cap"
        ),
        debt_ratio_cap=_finite_float(
            raw_model.get("debt_ratio_cap", 6178.0), "debt_ratio_cap"
        ),
        validation_min_recall=_finite_float(
            raw_model.get("validation_min_recall", 0.60), "validation_min_recall"
        ),
        threshold_step=_finite_float(
            raw_model.get("threshold_step", 0.01), "threshold_step"
        ),
        lr_reg_param=_finite_float(raw_model.get("lr_reg_param", 0.01), "lr_reg_param"),
        lr_max_iter=_positive_int(raw_model.get("lr_max_iter", 100), "lr_max_iter"),
        gbt_max_depth=_positive_int(
            raw_model.get("gbt_max_depth", 5), "gbt_max_depth"
        ),
        gbt_max_iter=_positive_int(raw_model.get("gbt_max_iter", 50), "gbt_max_iter"),
        gbt_step_size=_finite_float(raw_model.get("gbt_step_size", 0.1), "gbt_step_size"),
        seed=int(raw_model.get("seed", 42)),
    )
    if model.utilization_cap <= 0:
        raise ValueError("model.utilization_cap must be greater than 0")
    if model.debt_ratio_cap <= 0:
        raise ValueError("model.debt_ratio_cap must be greater than 0")
    if not 0 < model.validation_min_recall < 1:
        raise ValueError("model.validation_min_recall must be between 0 and 1")
    if not 0 < model.threshold_step <= 1:
        raise ValueError("model.threshold_step must be in (0, 1]")
    if model.lr_reg_param < 0:
        raise ValueError("model.lr_reg_param must be non-negative")
    if not 0 < model.gbt_step_size <= 1:
        raise ValueError("model.gbt_step_size must be in (0, 1]")
    return model


def _validate_split(split: SplitConfig) -> SplitConfig:
    ratios = (split.train_ratio, split.validation_ratio, split.test_ratio)
    if any(ratio <= 0 for ratio in ratios):
        raise ValueError("split ratios must all be positive")
    if not math.isclose(sum(ratios), 1.0, rel_tol=0.0, abs_tol=1e-9):
        raise ValueError("split ratios must sum to 1.0")
    return split


def _mapping_section(raw: Mapping[str, object], key: str) -> Mapping[str, object]:
    section = raw.get(key) or {}
    if not isinstance(section, Mapping):
        raise ValueError(f"{key} configuration must be a mapping")
    return section


def _load_kafka_config(
    raw_kafka: Mapping[str, object],
    overrides: Mapping[str, str],
) -> KafkaConfig:
    defaults = KafkaConfig()
    return KafkaConfig(
        bootstrap_servers=overrides.get(
            "KAFKA_BOOTSTRAP_SERVERS",
            raw_kafka.get("bootstrap_servers", defaults.bootstrap_servers),
        ),
        raw_topic=overrides.get(
            "KAFKA_RAW_TOPIC",
            raw_kafka.get("raw_topic", defaults.raw_topic),
        ),
        prediction_topic=overrides.get(
            "KAFKA_PREDICTION_TOPIC",
            raw_kafka.get("prediction_topic", defaults.prediction_topic),
        ),
        smoke_topic=overrides.get(
            "KAFKA_SMOKE_TOPIC",
            raw_kafka.get("smoke_topic", defaults.smoke_topic),
        ),
        partitions=raw_kafka.get("partitions", defaults.partitions),
        replication_factor=raw_kafka.get(
            "replication_factor",
            defaults.replication_factor,
        ),
    )


def _load_replay_config(raw_replay: Mapping[str, object]) -> ReplayConfig:
    defaults = ReplayConfig()
    start_time_value = raw_replay.get("start_time", defaults.start_time)
    if isinstance(start_time_value, str):
        try:
            start_time_value = datetime.fromisoformat(start_time_value)
        except ValueError as exc:
            raise ValueError("replay.start_time must be an ISO-8601 datetime") from exc
    return ReplayConfig(
        start_time=start_time_value,
        event_interval_ms=raw_replay.get("event_interval_ms", defaults.event_interval_ms),
        late_event_probability=raw_replay.get(
            "late_event_probability",
            defaults.late_event_probability,
        ),
        late_event_delay_seconds=raw_replay.get(
            "late_event_delay_seconds",
            defaults.late_event_delay_seconds,
        ),
        random_seed=raw_replay.get("random_seed", defaults.random_seed),
        rate_per_second=raw_replay.get("rate_per_second", defaults.rate_per_second),
    )


def _load_streaming_config(raw_streaming: Mapping[str, object]) -> StreamingConfig:
    defaults = StreamingConfig()
    return StreamingConfig(
        checkpoint_path=raw_streaming.get(
            "checkpoint_path",
            defaults.checkpoint_path,
        ),
        trigger_interval_seconds=raw_streaming.get(
            "trigger_interval_seconds",
            defaults.trigger_interval_seconds,
        ),
        starting_offsets=raw_streaming.get(
            "starting_offsets",
            defaults.starting_offsets,
        ),
    )


def _load_window_config(raw_window: Mapping[str, object]) -> WindowConfig:
    defaults = WindowConfig()
    return WindowConfig(
        checkpoint_path=raw_window.get(
            "checkpoint_path",
            defaults.checkpoint_path,
        ),
        trigger_interval_seconds=raw_window.get(
            "trigger_interval_seconds",
            defaults.trigger_interval_seconds,
        ),
        starting_offsets=raw_window.get(
            "starting_offsets",
            defaults.starting_offsets,
        ),
        window_duration=raw_window.get(
            "window_duration",
            defaults.window_duration,
        ),
        watermark_delay=raw_window.get(
            "watermark_delay",
            defaults.watermark_delay,
        ),
    )



def _load_dashboard_config(raw_dashboard: Mapping[str, object]) -> DashboardConfig:
    defaults = DashboardConfig()
    return DashboardConfig(
        host=raw_dashboard.get("host", defaults.host),
        port=raw_dashboard.get("port", defaults.port),
        poll_interval_ms=raw_dashboard.get(
            "poll_interval_ms",
            defaults.poll_interval_ms,
        ),
        recent_predictions_limit=raw_dashboard.get(
            "recent_predictions_limit",
            defaults.recent_predictions_limit,
        ),
        recent_windows_limit=raw_dashboard.get(
            "recent_windows_limit",
            defaults.recent_windows_limit,
        ),
    )


def load_config(
    env_file: str | Path | None = None,
    config_path: str | Path | None = None,
    environ: Mapping[str, str] | None = None,
) -> AppConfig:
    dotenv_values: dict[str, str] = {}
    if env_file is not None:
        env_path = Path(env_file)
        if not env_path.is_absolute():
            env_path = PROJECT_ROOT / env_path
        if not env_path.exists():
            raise FileNotFoundError(env_path)
        dotenv_values = _read_env_file(env_path)
    elif environ is None and (PROJECT_ROOT / ".env").exists():
        dotenv_values = _read_env_file(PROJECT_ROOT / ".env")

    process_values = dict(os.environ if environ is None else environ)
    overrides = dotenv_values | process_values

    app_env = overrides.get("APP_ENV", "local")
    path = _resolve_config_path(config_path, app_env)
    with path.open("r", encoding="utf-8") as handle:
        raw = yaml.safe_load(handle) or {}

    app_env = overrides.get("APP_ENV", str(raw.get("app_env", "local")))
    spark_master = overrides.get("SPARK_MASTER", str(raw["spark"]["master"]))
    raw_paths = raw["paths"]
    raw_split = raw["split"]
    raw_mysql = raw.get("mysql") or {}
    raw_model = raw.get("model") or {}
    raw_kafka = _mapping_section(raw, "kafka")
    raw_replay = _mapping_section(raw, "replay")
    raw_streaming = _mapping_section(raw, "streaming")
    raw_window = _mapping_section(raw, "window")
    raw_dashboard = _mapping_section(raw, "dashboard")
    split = _validate_split(
        SplitConfig(
            seed=int(overrides.get("SPLIT_SEED", raw_split["seed"])),
            train_ratio=float(overrides.get("TRAIN_RATIO", raw_split["train_ratio"])),
            validation_ratio=float(
                overrides.get("VALIDATION_RATIO", raw_split["validation_ratio"])
            ),
            test_ratio=float(overrides.get("TEST_RATIO", raw_split["test_ratio"])),
        )
    )

    return AppConfig(
        app_env=app_env,
        project_root=PROJECT_ROOT,
        spark_master=spark_master,
        raw_training_path=_as_resource_uri(
            overrides.get("RAW_TRAINING_PATH", raw_paths["raw_training"])
        ),
        raw_test_path=_as_resource_uri(
            overrides.get("RAW_TEST_PATH", raw_paths["raw_test"])
        ),
        cleaned_data_path=_as_resource_uri(
            overrides.get("CLEAN_DATA_PATH", raw_paths["cleaned_data"])
        ),
        replay_data_path=_as_resource_uri(
            overrides.get("REPLAY_DATA_PATH", raw_paths["replay_data"])
        ),
        split=split,
        mysql=MySQLConfig(
            host=str(overrides.get("MYSQL_HOST", raw_mysql.get("host", "127.0.0.1"))),
            port=int(overrides.get("MYSQL_PORT", raw_mysql.get("port", 3306))),
            database=str(
                overrides.get(
                    "MYSQL_DATABASE",
                    raw_mysql.get("database", "credit_default"),
                )
            ),
            user=str(overrides.get("MYSQL_USER", raw_mysql.get("user", "credit_user"))),
            password=str(overrides.get("MYSQL_PASSWORD", "")),
        ),
        model=_load_model_config(raw_model),
        kafka=_load_kafka_config(raw_kafka, overrides),
        replay=_load_replay_config(raw_replay),
        streaming=_load_streaming_config(raw_streaming),
        window=_load_window_config(raw_window),
        dashboard=_load_dashboard_config(raw_dashboard),
    )
