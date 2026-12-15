#!/usr/bin/env bash
# Run the S3 model training flow in local[2] or YARN mode from a selected YAML file.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  cat <<'USAGE'
用法: scripts/run_train.sh [configs/local.yaml|configs/yarn.yaml]

  configs/local.yaml  Spark local[2] + 本地 Parquet + 本地 MySQL
  configs/yarn.yaml   Spark on YARN + HDFS Parquet + 本地 MySQL

脚本会依次初始化 MySQL、校验 JDBC 驱动、打包源码，并提交 jobs/train_model.py。
USAGE
  exit 0
fi
if (( $# > 1 )); then
  printf '参数过多；使用 --help 查看用法\n' >&2
  exit 2
fi

CONFIG_PATH="${1:-configs/local.yaml}"

if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

[[ -f "$CONFIG_PATH" ]] || {
  printf '配置文件不存在: %s\n' "$CONFIG_PATH" >&2
  exit 2
}

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
JDBC_JAR="$ROOT_DIR/lib/jdbc/mysql-connector-j-8.4.0.jar"
SOURCE_ZIP="$ROOT_DIR/dist/credit_default_src.zip"

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON="$PYTHON_BIN"
export PYSPARK_DRIVER_PYTHON="$PYTHON_BIN"

bash "$ROOT_DIR/scripts/init_mysql.sh"
bash "$ROOT_DIR/scripts/bootstrap_jdbc.sh"
bash "$ROOT_DIR/scripts/package_src.sh"

SPARK_MASTER="$(
  "$PYTHON_BIN" - "$CONFIG_PATH" <<'PY'
import os
import sys

from credit_default.config import load_config, mysql_environ

config = load_config(config_path=sys.argv[1], environ=mysql_environ(os.environ))
print(config.spark_master)
PY
)"

exec spark-submit \
  --master "$SPARK_MASTER" \
  --name s3-model-training \
  --jars "$JDBC_JAR" \
  --py-files "$SOURCE_ZIP" \
  --conf "spark.pyspark.python=$PYTHON_BIN" \
  --conf "spark.pyspark.driver.python=$PYTHON_BIN" \
  --conf "spark.yarn.appMasterEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  --conf "spark.executorEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.executorEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  "$ROOT_DIR/jobs/train_model.py" \
  --config "$CONFIG_PATH"
