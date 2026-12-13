from pathlib import Path
from urllib.parse import urlparse

import pytest

from credit_default.config import SplitConfig, load_config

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
