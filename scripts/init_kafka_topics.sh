#!/usr/bin/env bash
# Idempotently create the S4 Kafka topics from project configuration.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/init_kafka_topics.sh [configs/local.yaml|configs/yarn.yaml]

从项目配置读取 bootstrap_servers、partitions 和 replication_factor，并依次幂等创建：
  credit_applications         原始申请消息 topic
  credit_predictions          预测消息 topic（S4 只创建，不写入）
  credit_applications_smoke   Spark Kafka connector smoke topic

默认配置为 configs/local.yaml。已存在的 topic 只报告状态，不修改、不删除、不重建。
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

CONFIG_PATH="${1:-configs/local.yaml}"
if [[ ! -f "$CONFIG_PATH" ]]; then
  printf '配置文件不存在: %s\n' "$CONFIG_PATH" >&2
  exit 2
fi

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_TOPICS_BIN="$KAFKA_HOME/bin/kafka-topics.sh"

if [[ ! -x "$PYTHON_BIN" ]]; then
  printf '缺少可执行的 Python: %s\n' "$PYTHON_BIN" >&2
  exit 2
fi
if [[ ! -x "$KAFKA_TOPICS_BIN" ]]; then
  printf '缺少可执行的 Kafka topic 工具: %s\n' "$KAFKA_TOPICS_BIN" >&2
  exit 2
fi

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"

CONFIG_VALUES_RAW="$(
  "$PYTHON_BIN" - "$CONFIG_PATH" <<'PY'
import sys

from credit_default.config import load_config

config = load_config(config_path=sys.argv[1])
print(config.kafka.bootstrap_servers)
print(config.kafka.raw_topic)
print(config.kafka.prediction_topic)
print(config.kafka.smoke_topic)
print(config.kafka.partitions)
print(config.kafka.replication_factor)
PY
)" || {
  printf '无法从配置读取 Kafka topic 设置: %s\n' "$CONFIG_PATH" >&2
  exit 2
}

mapfile -t CONFIG_VALUES <<< "$CONFIG_VALUES_RAW"
if (( ${#CONFIG_VALUES[@]} != 6 )); then
  printf '配置返回的 Kafka topic 参数数量不符合预期: %s\n' "${#CONFIG_VALUES[@]}" >&2
  exit 2
fi

BOOTSTRAP_SERVERS="${CONFIG_VALUES[0]}"
RAW_TOPIC="${CONFIG_VALUES[1]}"
PREDICTION_TOPIC="${CONFIG_VALUES[2]}"
SMOKE_TOPIC="${CONFIG_VALUES[3]}"
PARTITIONS="${CONFIG_VALUES[4]}"
REPLICATION_FACTOR="${CONFIG_VALUES[5]}"

if [[ -z "$BOOTSTRAP_SERVERS" || -z "$RAW_TOPIC" || -z "$PREDICTION_TOPIC" || -z "$SMOKE_TOPIC" || -z "$PARTITIONS" || -z "$REPLICATION_FACTOR" ]]; then
  printf 'Kafka topic 配置包含空值: %s\n' "$CONFIG_PATH" >&2
  exit 2
fi

for topic in "$RAW_TOPIC" "$PREDICTION_TOPIC" "$SMOKE_TOPIC"; do
  if ! existing_topics="$("$KAFKA_TOPICS_BIN" --bootstrap-server "$BOOTSTRAP_SERVERS" --list)"; then
    printf '无法连接 Kafka 或读取 topic 列表: bootstrap=%s\n' "$BOOTSTRAP_SERVERS" >&2
    exit 1
  fi

  if grep -Fxq -- "$topic" <<< "$existing_topics"; then
    printf '[EXISTS] topic=%s\n' "$topic"
    continue
  fi

  if ! "$KAFKA_TOPICS_BIN" \
    --create \
    --if-not-exists \
    --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION_FACTOR" \
    --bootstrap-server "$BOOTSTRAP_SERVERS" \
    --topic "$topic"; then
    printf '创建 Kafka topic 失败: topic=%s bootstrap=%s\n' "$topic" "$BOOTSTRAP_SERVERS" >&2
    exit 1
  fi
  printf '[CREATED] topic=%s partitions=%s replication_factor=%s\n' "$topic" "$PARTITIONS" "$REPLICATION_FACTOR"
done
