#!/usr/bin/env bash
# Run the S5 online inference streaming application on local[2] or YARN.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/run_stream.sh [configs/local.yaml|configs/yarn.yaml] [job options...]

S5 在线推理：消费 s4-v1 原始 Kafka 事件，加载已保存的 PipelineModel，
幂等写入 MySQL，并发布到 prediction topic。

配置:
  configs/local.yaml   本地 Spark + 本地 Kafka 连接
  configs/yarn.yaml    Spark on YARN 提交

可透传的 job 参数:
  --checkpoint-path PATH       覆盖配置中的 streaming.checkpoint_path
  --starting-offsets OFFSET    earliest 或 latest；无 checkpoint 时生效
  --once                       使用 availableNow 运行一个可用微批后退出

脚本会先校验配置和参数，再依次初始化 MySQL、校验 JDBC、打包源码，
最后提交 jobs/streaming_app.py。checkpoint 会被复用，不会自动清空。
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

SPARK_MASTER="$(
  "$PYTHON_BIN" - "$CONFIG_PATH" "$@" <<'PY'
import sys

from credit_default.config import load_config
from jobs.streaming_app import build_parser, resolve_startup_settings

parser = build_parser()
args = parser.parse_args(["--config", sys.argv[1], *sys.argv[2:]])
config, _, _ = resolve_startup_settings(args)
print(config.spark_master)
PY
)"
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
  --name s5-online-inference \
  --jars "$JDBC_JAR" \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  --py-files "$SOURCE_ZIP" \
  --conf "spark.jars.ivy=$IVY_DIR" \
  --conf "spark.pyspark.python=$PYTHON_BIN" \
  --conf "spark.pyspark.driver.python=$PYTHON_BIN" \
  --conf "spark.yarn.appMasterEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.yarn.appMasterEnv.PYTHONPATH=$ROOT_DIR/src" \
  --conf "spark.yarn.appMasterEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  --conf "spark.executorEnv.CREDIT_DEFAULT_PROJECT_ROOT=$ROOT_DIR" \
  --conf "spark.executorEnv.PYTHONPATH=$ROOT_DIR/src" \
  --conf "spark.executorEnv.PYSPARK_PYTHON=$PYTHON_BIN" \
  "$ROOT_DIR/jobs/streaming_app.py" \
  --config "$CONFIG_PATH" \
  "$@"
