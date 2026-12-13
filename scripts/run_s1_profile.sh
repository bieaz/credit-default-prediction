#!/usr/bin/env bash
# Generate the S1 data profile from the selected environment config.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if (( $# > 2 )); then
  printf '用法: %s [config.yaml] [output.json]\n' "$0" >&2
  exit 2
fi

CONFIG_PATH="${1:-configs/local.yaml}"
OUTPUT_PATH="${2:-reports/s1/data_profile.json}"
PYTHON_BIN="$ROOT_DIR/.venv/bin/python"

if [[ -f "$ROOT_DIR/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "$ROOT_DIR/.env"
  set +a
fi

export PYSPARK_PYTHON="${PYSPARK_PYTHON:-$PYTHON_BIN}"
export PYSPARK_DRIVER_PYTHON="${PYSPARK_DRIVER_PYTHON:-$PYTHON_BIN}"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"

SPARK_MASTER="$("$PYTHON_BIN" -c \
  'import sys; from credit_default.config import load_config; print(load_config(config_path=sys.argv[1], environ={}).spark_master)' \
  "$CONFIG_PATH")"

exec spark-submit \
  --master "$SPARK_MASTER" \
  --conf "spark.pyspark.python=$PYSPARK_PYTHON" \
  "$ROOT_DIR/jobs/s1_profile_data.py" \
  --config "$CONFIG_PATH" \
  --output "$OUTPUT_PATH"
