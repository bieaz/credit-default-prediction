#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_SCRIPT="$ROOT_DIR/scripts/cluster.sh"
ENV_FILE="$ROOT_DIR/.env"

fail() {
  printf '[FAIL] %s\n' "$1" >&2
  exit 1
}

[[ -f "$CLUSTER_SCRIPT" ]] || fail "scripts/cluster.sh 缺失"
[[ -f "$ENV_FILE" ]] || fail ".env 缺失"

bash -n "$CLUSTER_SCRIPT"
help_output="$(bash "$CLUSTER_SCRIPT" help)"
for command_name in start status stop; do
  printf '%s\n' "$help_output" | grep -q "$command_name" || fail "帮助缺少 $command_name"
done

status_output="$(bash "$CLUSTER_SCRIPT" status)"
for component in HDFS YARN ZooKeeper Kafka MySQL; do
  printf '%s\n' "$status_output" | grep -q "$component" || fail "status 缺少 $component"
done
printf '[PASS] cluster.sh 帮助与整体状态检查通过\n'
