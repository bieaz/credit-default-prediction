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
