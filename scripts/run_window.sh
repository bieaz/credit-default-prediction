#!/usr/bin/env bash
# Run the S6 event-time window aggregation application on local[2] or YARN.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/run_window.sh [configs/local.yaml|configs/yarn.yaml] [job options...]

S6 Watermark 窗口聚合：只消费 prediction topic，按 event_time 声明 Watermark，
在 Watermark 状态范围内去重并聚合已完成窗口，幂等写入 MySQL stream_window_metrics。

配置:
  configs/local.yaml   本地 Spark + 本地 Kafka 连接
  configs/yarn.yaml    Spark on YARN 提交

可透传的 job 参数:
  --checkpoint-path PATH       覆盖配置中的 window.checkpoint_path
  --starting-offsets OFFSET    earliest 或 latest；无 checkpoint 时生效
  --window-duration INTERVAL   覆盖 window.window_duration，默认 10 seconds
  --watermark-delay INTERVAL   覆盖 window.watermark_delay，默认 20 seconds
  --once                       使用 availableNow 运行一个可用微批后退出

脚本会先校验配置和参数，再依次初始化 MySQL、校验 JDBC、打包源码，
最后提交 jobs/window_app.py。checkpoint 会被复用，不会自动清空。
修改窗口时长或 Watermark 延迟时必须使用新的 checkpoint 和隔离事件范围。
USAGE
}

if [[ "${1:-}" == "--help" || "${1:-}" == "-h" ]]; then
  usage
  exit 0
fi

for arg in "$@"; do
  if [[ "$arg" == "--help" || "$arg" == "-h" ]]; then
    usage
    exit 0
  fi
done

CONFIG_PATH="${1:-configs/local.yaml}"
if (( $# > 0 )); then
  shift
fi

if [[ ! -f "$CONFIG_PATH" ]]; then
  printf '配置文件不存在: %s\n' "$CONFIG_PATH" >&2
  exit 2
fi

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
JDBC_JAR="$ROOT_DIR/lib/jdbc/mysql-connector-j-8.4.0.jar"
SOURCE_ZIP="$ROOT_DIR/dist/credit_default_src.zip"
IVY_DIR="$ROOT_DIR/lib/kafka/ivy"

if [[ ! -x "$PYTHON_BIN" ]]; then
  printf '缺少可执行的虚拟环境 Python: %s\n' "$PYTHON_BIN" >&2
  exit 2
fi

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"
export PYSPARK_PYTHON="$PYTHON_BIN"
export PYSPARK_DRIVER_PYTHON="$PYTHON_BIN"

if ! SPARK_MASTER="$(
  "$PYTHON_BIN" - "$CONFIG_PATH" "$@" <<'PY'
import sys

from jobs.window_app import (
    _safe_exception_text,
    build_parser,
    resolve_startup_settings,
)

try:
    parser = build_parser()
    args = parser.parse_args(["--config", sys.argv[1], *sys.argv[2:]])
    config, _, _ = resolve_startup_settings(args)
except SystemExit:
    raise
except Exception as exc:
    print(f"error: {_safe_exception_text(exc)}", file=sys.stderr, flush=True)
    raise SystemExit(2)
print(config.spark_master)
PY
)"; then
  exit 2
fi
if [[ -z "$SPARK_MASTER" ]]; then
  printf '配置缺少 spark.master\n' >&2
  exit 2
fi

bash "$ROOT_DIR/scripts/init_mysql.sh"
bash "$ROOT_DIR/scripts/bootstrap_jdbc.sh"
bash "$ROOT_DIR/scripts/package_src.sh"
mkdir -p "$IVY_DIR"

exec spark-submit \
  --master "$SPARK_MASTER" \
  --name s6-watermark-windows \
  --jars "$JDBC_JAR" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --py-files "$SOURCE_ZIP" \
  --conf "spark.jars.ivy=$IVY_DIR" \
  --conf "spark.sql.session.timeZone=Asia/Shanghai" \
  --conf "spark.pyspark.python=$PYTHON_BIN" \
  --conf "spark.pyspark.driver.python=$PYTHON_BIN" \
  --conf "spark.yarn.appMasterEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.yarn.appMasterEnv.PYTHONPATH=$ROOT_DIR/src" \
  --conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  --conf "spark.executorEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.executorEnv.PYTHONPATH=$ROOT_DIR/src" \
  --conf "spark.executorEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  "$ROOT_DIR/jobs/window_app.py" \
  --config "$CONFIG_PATH" \
  "$@"
