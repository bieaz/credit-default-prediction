"""Application configuration loaded from YAML, dotenv, and environment values."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping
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


def mysql_environ(environ: Mapping[str, str]) -> dict[str, str]:
    """Extract only MySQL keys so unrelated shell values cannot alter YAML."""
    return {key: environ[key] for key in MYSQL_ENV_KEYS if key in environ}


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
    )
