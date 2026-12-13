"""Application configuration loaded from YAML, dotenv, and environment values."""

from __future__ import annotations

import math
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping
from urllib.parse import urlparse

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class SplitConfig:
    seed: int
    train_ratio: float
    validation_ratio: float
    test_ratio: float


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
    )
