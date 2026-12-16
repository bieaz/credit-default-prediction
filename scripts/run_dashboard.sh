#!/usr/bin/env bash
# Run the read-only S7 Dashboard web server without starting Spark.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/run_dashboard.sh [configs/local.yaml] [--host HOST] [--port PORT]

启动 S7 只读 Dashboard（Flask + 本地 ECharts 静态资源），不启动 Spark/JVM，
不初始化 MySQL，也不写入数据库或输出密码。

参数:
  configs/local.yaml   配置文件，默认 configs/local.yaml
  --config PATH        等价地指定配置文件
  --host HOST          覆盖 dashboard.host
  --port PORT          覆盖 dashboard.port（1..65535）
  -h, --help           显示本帮助

启动后默认访问 http://127.0.0.1:8050/，健康检查为 /healthz。
USAGE
}

die_usage() {
  printf '参数错误: %s\n使用 --help 查看用法\n' "$*" >&2
  exit 2
}

CONFIG_PATH="configs/local.yaml"
CONFIG_SEEN=0
HOST_OVERRIDE=""
PORT_OVERRIDE=""

while (( $# > 0 )); do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --config)
      (( $# >= 2 )) || die_usage "--config 缺少路径"
      CONFIG_PATH="$2"
      CONFIG_SEEN=1
      shift 2
      ;;
    --host)
      (( $# >= 2 )) || die_usage "--host 缺少值"
      HOST_OVERRIDE="$2"
      shift 2
      ;;
    --port)
      (( $# >= 2 )) || die_usage "--port 缺少值"
      PORT_OVERRIDE="$2"
      shift 2
      ;;
    -*)
      die_usage "未知选项 $1"
      ;;
    *)
      (( CONFIG_SEEN == 0 )) || die_usage "只允许一个配置文件参数"
      CONFIG_PATH="$1"
      CONFIG_SEEN=1
      shift
      ;;
  esac
done

[[ -f "$CONFIG_PATH" ]] || die_usage "配置文件不存在: $CONFIG_PATH"

if [[ -n "$HOST_OVERRIDE" && ! "$HOST_OVERRIDE" =~ ^[^[:space:]]+$ ]]; then
  die_usage "--host 必须是非空且不含空白的字符串"
fi
if [[ -n "$PORT_OVERRIDE" ]]; then
  [[ "$PORT_OVERRIDE" =~ ^[0-9]+$ ]] || die_usage "--port 必须是 1..65535 的整数"
  (( PORT_OVERRIDE >= 1 && PORT_OVERRIDE <= 65535 )) || \
    die_usage "--port 必须是 1..65535 的整数"
fi

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
if [[ ! -x "$PYTHON_BIN" ]]; then
  printf '缺少可执行的虚拟环境 Python: %s\n' "$PYTHON_BIN" >&2
  exit 2
fi

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src:$ROOT_DIR${PYTHONPATH:+:$PYTHONPATH}"

APP_ARGS=(--config "$CONFIG_PATH")
if [[ -n "$HOST_OVERRIDE" ]]; then
  APP_ARGS+=(--host "$HOST_OVERRIDE")
fi
if [[ -n "$PORT_OVERRIDE" ]]; then
  APP_ARGS+=(--port "$PORT_OVERRIDE")
fi

exec "$PYTHON_BIN" -m dashboard.app "${APP_ARGS[@]}"
