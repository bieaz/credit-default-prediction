#!/usr/bin/env bash
# Run the S4 minimal Spark Kafka connector smoke test on YARN.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/run_kafka_smoke.sh [configs/yarn.yaml]

在 YARN 上提交 jobs/kafka_connector_smoke.py，固定使用 connector:
  org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
Ivy 缓存存放在 lib/kafka/ivy；仅允许 spark.master=yarn 的配置。
默认配置为 configs/yarn.yaml。
USAGE
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
  exit 0
fi
if (( $# > 1 )); then
  printf '参数过多；使用 --help 查看用法\n' >&2
  exit 2
fi

CONFIG_PATH="${1:-configs/yarn.yaml}"
if [[ ! -f "$CONFIG_PATH" ]]; then
  printf '配置文件不存在: %s\n' "$CONFIG_PATH" >&2
  exit 2
fi

if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}"
SMOKE_TOPIC="${KAFKA_SMOKE_TOPIC:-credit_applications_smoke}"

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON="$PYTHON_BIN"
export PYSPARK_DRIVER_PYTHON="$PYTHON_BIN"

CONFIG_VALUES="$(
  "$PYTHON_BIN" - "$CONFIG_PATH" <<'PY'
import os
import sys

from credit_default.config import load_config

config = load_config(config_path=sys.argv[1], environ=os.environ)
print(config.spark_master)
print(config.replay_data_path)
PY
)"
SPARK_MASTER="$(printf '%s\n' "$CONFIG_VALUES" | sed -n '1p')"
REPLAY_DATA_PATH="$(printf '%s\n' "$CONFIG_VALUES" | sed -n '2p')"

if [[ "$SPARK_MASTER" != "yarn" ]]; then
  printf 'Kafka connector smoke 只允许 spark.master=yarn，当前为: %s\n' "$SPARK_MASTER" >&2
  exit 2
fi
if [[ -z "$REPLAY_DATA_PATH" ]]; then
  printf '配置缺少 replay_data_path\n' >&2
  exit 2
fi

KAFKA_TOPICS_BIN="$KAFKA_HOME/bin/kafka-topics.sh"
if [[ ! -x "$KAFKA_TOPICS_BIN" ]]; then
  printf '缺少可执行的 Kafka topic 工具: %s\n' "$KAFKA_TOPICS_BIN" >&2
  exit 2
fi

"$KAFKA_TOPICS_BIN" \
  --create \
  --if-not-exists \
  --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
  --topic "$SMOKE_TOPIC" \
  --partitions 1 \
  --replication-factor 1 >/dev/null

SMOKE_ROOT="${REPLAY_DATA_PATH%/}/kafka_smoke"
OUTPUT_PATH="$SMOKE_ROOT/output"
CHECKPOINT_PATH="$SMOKE_ROOT/checkpoint"
IVY_DIR="$ROOT_DIR/lib/kafka/ivy"
mkdir -p "$IVY_DIR"

exec spark-submit \
  --master yarn \
  --deploy-mode client \
  --name s4-kafka-connector-smoke \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --conf "spark.jars.ivy=$IVY_DIR" \
  --conf "spark.pyspark.python=$PYTHON_BIN" \
  --conf "spark.pyspark.driver.python=$PYTHON_BIN" \
  --conf "spark.executorEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  --conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  --conf "spark.executorEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.yarn.appMasterEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  "$ROOT_DIR/jobs/kafka_connector_smoke.py" \
  --bootstrap-servers "$KAFKA_BOOTSTRAP_SERVERS" \
  --topic "$SMOKE_TOPIC" \
  --checkpoint-path "$CHECKPOINT_PATH" \
  --output-path "$OUTPUT_PATH" \
  --starting-offsets earliest
