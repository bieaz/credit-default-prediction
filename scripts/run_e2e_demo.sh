#!/usr/bin/env bash
# Orchestrate a local S7 Kafka -> S5 -> S6 -> MySQL -> Dashboard verification.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

usage() {
  cat <<'USAGE'
用法: scripts/run_e2e_demo.sh [configs/local.yaml] [options...]

仅在本地 Spark（spark.master 以 local 开头）编排 S7 演示：启动自有 Flask，
用独立 checkpoint 和 latest offset 启动自有 S5/S6 流进程，有限回放事件，
然后轮询 /api/dashboard 确认预测数或已完成窗口数出现增量。

前置条件：Kafka、MySQL、三个 topic 与 10 张 MySQL 表已就绪；脚本不启动或停止
集群，不创建/删除/重置 topic、checkpoint 或既有数据，只停止自己启动的进程。

缓存参数:
  --stream-checkpoint PATH     独立 S5 checkpoint，默认 data/checkpoints/s7_demo_stream
  --window-checkpoint PATH     独立 S6 checkpoint，默认 data/checkpoints/s7_demo_windows
  --window-duration INTERVAL   覆盖 window.window_duration，默认 10 seconds
  --watermark-delay INTERVAL   覆盖 window.watermark_delay，默认 20 seconds

回放参数:
  --replay-limit N             本次回放条数，默认 40（需足以推进 Watermark）
  --replay-rate FLOAT          每秒回放数，0 表示不限速，默认 0
  --replay-start-time ISO8601  本轮隔离 event_time 起点；默认使用当前 +08:00 时间

运行参数:
  --host HOST                  覆盖 Dashboard host
  --port PORT                  覆盖 Dashboard port
  --startup-timeout SECONDS    Dashboard 健康检查与流查询就绪超时，默认 180
  --increment-timeout SECONDS  等待 Dashboard 增量超时，默认 180
  -h, --help                   显示本帮助

修改 window_duration 或 watermark_delay 再次运行时，必须同时指定新的
--window-checkpoint。无数据增量时会超时失败，并提示可能是 (application_id,
model_version) 幂等键已存在或事件不足以推进 Watermark。
USAGE
}

die_usage() {
  printf '参数错误: %s\n使用 --help 查看用法\n' "$*" >&2
  exit 2
}

fail_runtime() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

CONFIG_PATH="configs/local.yaml"
CONFIG_SEEN=0
REPLAY_LIMIT="40"
REPLAY_RATE="0"
REPLAY_START_TIME=""
STREAM_CHECKPOINT="data/checkpoints/s7_demo_stream"
WINDOW_CHECKPOINT="data/checkpoints/s7_demo_windows"
WINDOW_DURATION="10 seconds"
WATERMARK_DELAY="20 seconds"
HOST_OVERRIDE=""
PORT_OVERRIDE=""
STARTUP_TIMEOUT="180"
INCREMENT_TIMEOUT="180"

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
    --replay-limit)
      (( $# >= 2 )) || die_usage "--replay-limit 缺少值"
      REPLAY_LIMIT="$2"
      shift 2
      ;;
    --replay-rate)
      (( $# >= 2 )) || die_usage "--replay-rate 缺少值"
      REPLAY_RATE="$2"
      shift 2
      ;;
    --replay-start-time)
      (( $# >= 2 )) || die_usage "--replay-start-time 缺少值"
      REPLAY_START_TIME="$2"
      shift 2
      ;;
    --stream-checkpoint)
      (( $# >= 2 )) || die_usage "--stream-checkpoint 缺少路径"
      STREAM_CHECKPOINT="$2"
      shift 2
      ;;
    --window-checkpoint)
      (( $# >= 2 )) || die_usage "--window-checkpoint 缺少路径"
      WINDOW_CHECKPOINT="$2"
      shift 2
      ;;
    --window-duration)
      (( $# >= 2 )) || die_usage "--window-duration 缺少值"
      WINDOW_DURATION="$2"
      shift 2
      ;;
    --watermark-delay)
      (( $# >= 2 )) || die_usage "--watermark-delay 缺少值"
      WATERMARK_DELAY="$2"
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
    --startup-timeout)
      (( $# >= 2 )) || die_usage "--startup-timeout 缺少值"
      STARTUP_TIMEOUT="$2"
      shift 2
      ;;
    --increment-timeout)
      (( $# >= 2 )) || die_usage "--increment-timeout 缺少值"
      INCREMENT_TIMEOUT="$2"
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

PYTHON_BIN="$ROOT_DIR/.venv/bin/python"
if [[ ! -x "$PYTHON_BIN" ]]; then
  printf '缺少可执行的虚拟环境 Python: %s\n' "$PYTHON_BIN" >&2
  exit 2
fi

DASHBOARD_PID=""
STREAM_PID=""
WINDOW_PID=""
DEMO_LOG_DIR=""

stop_pid() {
  local pid="${1:-}"
  if [[ -n "$pid" ]] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    for _ in {1..50}; do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  if [[ -n "$pid" ]]; then
    wait "$pid" 2>/dev/null || true
  fi
}

cleanup() {
  local status=$?
  trap - EXIT INT TERM HUP
  stop_pid "$WINDOW_PID"
  stop_pid "$STREAM_PID"
  stop_pid "$DASHBOARD_PID"
  if [[ -n "$DEMO_LOG_DIR" && -d "$DEMO_LOG_DIR" ]]; then
    rm -f "$DEMO_LOG_DIR"/*.log "$DEMO_LOG_DIR"/*.json "$DEMO_LOG_DIR"/replay.yaml 2>/dev/null || true
    rmdir "$DEMO_LOG_DIR" 2>/dev/null || true
  fi
  exit "$status"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM HUP

DEMO_LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/credit-default-s7-demo.XXXXXX")"
REPLAY_CONFIG_PATH="$DEMO_LOG_DIR/replay.yaml"

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src:$ROOT_DIR${PYTHONPATH:+:$PYTHONPATH}"

set +e
PRECHECK_RAW="$(
  "$PYTHON_BIN" - \
    "$CONFIG_PATH" \
    "$REPLAY_LIMIT" \
    "$REPLAY_RATE" \
    "$REPLAY_START_TIME" \
    "$STREAM_CHECKPOINT" \
    "$WINDOW_CHECKPOINT" \
    "$WINDOW_DURATION" \
    "$WATERMARK_DELAY" \
    "$HOST_OVERRIDE" \
    "$PORT_OVERRIDE" \
    "$STARTUP_TIMEOUT" \
    "$INCREMENT_TIMEOUT" \
    "$REPLAY_CONFIG_PATH" <<'PY'
from __future__ import annotations

import math
import sys
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

import yaml

from credit_default.config import load_config


def fail(message: str) -> None:
    print(f"参数错误: {message}", file=sys.stderr)
    raise SystemExit(2)


(
    config_path,
    replay_limit_raw,
    replay_rate_raw,
    replay_start_raw,
    stream_checkpoint,
    window_checkpoint,
    window_duration,
    watermark_delay,
    host_override,
    port_override,
    startup_timeout_raw,
    increment_timeout_raw,
    replay_config_path,
) = sys.argv[1:]

try:
    config = load_config(config_path=config_path)
except (FileNotFoundError, OSError, ValueError) as exc:
    fail(str(exc))

if not config.spark_master.startswith("local"):
    fail("run_e2e_demo.sh 只支持 spark.master=local*")

try:
    replay_limit = int(replay_limit_raw, 10)
    if replay_limit <= 0:
        raise ValueError
except ValueError:
    fail("--replay-limit 必须是正整数")

try:
    replay_rate = float(replay_rate_raw)
    if not math.isfinite(replay_rate) or replay_rate < 0:
        raise ValueError
except ValueError:
    fail("--replay-rate 必须是有限的非负数")

try:
    startup_timeout = int(startup_timeout_raw, 10)
    increment_timeout = int(increment_timeout_raw, 10)
    if startup_timeout <= 0 or increment_timeout <= 0:
        raise ValueError
except ValueError:
    fail("超时参数必须是正整数秒")

try:
    streaming = replace(config.streaming, checkpoint_path=stream_checkpoint)
    window = replace(
        config.window,
        checkpoint_path=window_checkpoint,
        window_duration=window_duration,
        watermark_delay=watermark_delay,
    )
except ValueError as exc:
    fail(str(exc))

def local_checkpoint_path(value: str) -> Path | None:
    parsed = urlparse(value)
    if parsed.scheme not in {"", "file"}:
        return None
    if parsed.scheme == "file":
        if parsed.netloc not in {"", "localhost"}:
            return None
        candidate = Path(unquote(parsed.path))
    else:
        candidate = Path(value).expanduser()
        if not candidate.is_absolute():
            candidate = config.project_root / candidate
    return candidate.resolve()


def spark_checkpoint_uri(value: str) -> str:
    parsed = urlparse(value)
    if parsed.scheme:
        return value
    candidate = local_checkpoint_path(value)
    assert candidate is not None
    return candidate.as_uri()


for label, checkpoint in (
    ("--stream-checkpoint", streaming.checkpoint_path),
    ("--window-checkpoint", window.checkpoint_path),
):
    candidate = local_checkpoint_path(checkpoint)
    if candidate is not None and candidate.exists() and not candidate.is_dir():
        fail(f"{label} 不能指向已有文件")

stream_checkpoint_uri = spark_checkpoint_uri(streaming.checkpoint_path)
window_checkpoint_uri = spark_checkpoint_uri(window.checkpoint_path)
if stream_checkpoint_uri == window_checkpoint_uri:
    fail("S5 与 S6 必须使用不同 checkpoint")

if replay_start_raw:
    try:
        replay_start = datetime.fromisoformat(replay_start_raw)
    except ValueError:
        fail("--replay-start-time 必须是合法 ISO-8601 时间")
    if replay_start.tzinfo is None or replay_start.utcoffset() is None:
        fail("--replay-start-time 必须包含时区")
else:
    replay_start = datetime.now(timezone(timedelta(hours=8))).replace(microsecond=0)

dashboard_host = host_override or config.dashboard.host
dashboard_port = int(port_override, 10) if port_override else config.dashboard.port
if (
    not dashboard_host
    or dashboard_host != dashboard_host.strip()
    or any(ch.isspace() for ch in dashboard_host)
):
    fail("--host 必须是非空且不含空白的字符串")
if not 1 <= dashboard_port <= 65535:
    fail("--port 必须是 1..65535 的整数")

try:
    raw_config = yaml.safe_load(Path(config_path).read_text(encoding="utf-8")) or {}
    if not isinstance(raw_config, dict):
        raise ValueError("配置文件顶层必须是映射")
    raw_replay = raw_config.get("replay")
    if raw_replay is None:
        raw_replay = {}
    if not isinstance(raw_replay, dict):
        raise ValueError("replay 配置必须是映射")
    raw_replay["start_time"] = replay_start.isoformat()
    raw_config["replay"] = raw_replay
    Path(replay_config_path).write_text(
        yaml.safe_dump(raw_config, allow_unicode=True, sort_keys=False),
        encoding="utf-8",
    )
except (OSError, ValueError, yaml.YAMLError) as exc:
    fail(f"无法生成本轮回放临时配置: {exc}")

print(config.kafka.bootstrap_servers)
print(config.kafka.raw_topic)
print(config.kafka.prediction_topic)
print(config.kafka.smoke_topic)
print(dashboard_host)
print(dashboard_port)
print(replay_limit)
print(f"{replay_rate:g}")
print(replay_start.isoformat())
print(window.window_duration)
print(window.watermark_delay)
print(startup_timeout)
print(increment_timeout)
print(stream_checkpoint_uri)
print(window_checkpoint_uri)
PY
)"
PRECHECK_STATUS=$?
set -e
if (( PRECHECK_STATUS != 0 )); then
  exit "$PRECHECK_STATUS"
fi

mapfile -t PRECHECK <<< "$PRECHECK_RAW"
if (( ${#PRECHECK[@]} != 15 )); then
  fail_runtime "配置预检输出数量不符合预期: ${#PRECHECK[@]}"
fi

BOOTSTRAP_SERVERS="${PRECHECK[0]}"
RAW_TOPIC="${PRECHECK[1]}"
PREDICTION_TOPIC="${PRECHECK[2]}"
SMOKE_TOPIC="${PRECHECK[3]}"
DASHBOARD_HOST="${PRECHECK[4]}"
DASHBOARD_PORT="${PRECHECK[5]}"
REPLAY_LIMIT="${PRECHECK[6]}"
REPLAY_RATE="${PRECHECK[7]}"
REPLAY_START_TIME="${PRECHECK[8]}"
WINDOW_DURATION="${PRECHECK[9]}"
WATERMARK_DELAY="${PRECHECK[10]}"
STARTUP_TIMEOUT="${PRECHECK[11]}"
INCREMENT_TIMEOUT="${PRECHECK[12]}"
STREAM_CHECKPOINT_URI="${PRECHECK[13]}"
WINDOW_CHECKPOINT_URI="${PRECHECK[14]}"

if [[ "$DASHBOARD_HOST" == "0.0.0.0" ]]; then
  DASHBOARD_URL_HOST="127.0.0.1"
else
  DASHBOARD_URL_HOST="$DASHBOARD_HOST"
fi
DASHBOARD_URL="http://${DASHBOARD_URL_HOST}:${DASHBOARD_PORT}"

command -v spark-submit >/dev/null 2>&1 || \
  fail_runtime "缺少 spark-submit，无法启动本地 S5/S6 流进程"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
KAFKA_TOPICS_BIN="$KAFKA_HOME/bin/kafka-topics.sh"
[[ -x "$KAFKA_TOPICS_BIN" ]] || \
  fail_runtime "缺少 Kafka topic 工具: $KAFKA_TOPICS_BIN"

TOPIC_LIST="$("$KAFKA_TOPICS_BIN" --bootstrap-server "$BOOTSTRAP_SERVERS" --list)" || \
  fail_runtime "无法连接 Kafka 或读取 topic 列表: $BOOTSTRAP_SERVERS"
for topic in "$RAW_TOPIC" "$PREDICTION_TOPIC" "$SMOKE_TOPIC"; do
  grep -Fxq -- "$topic" <<< "$TOPIC_LIST" || \
    fail_runtime "缺少 Kafka topic: $topic；请按 README 手动初始化 topic（演示脚本不会自动创建）"
done

"$PYTHON_BIN" - "$CONFIG_PATH" <<'PY' || \
  fail_runtime "MySQL 连接失败或 10 张业务表未全部就绪（演示脚本不会自动创建表）"
from __future__ import annotations

import sys

import pymysql

from credit_default.config import load_config

REQUIRED_TABLES = {
    "eda_column_profile",
    "eda_default_rate_by_utilization",
    "eda_default_rate_by_age",
    "eda_default_rate_by_delinquency",
    "eda_missing_income_analysis",
    "model_comparison",
    "stream_predictions",
    "stream_predictions_stage",
    "stream_window_metrics",
    "stream_window_metrics_stage",
}

try:
    config = load_config(config_path=sys.argv[1])
    connection = pymysql.connect(
        host=config.mysql.host,
        port=config.mysql.port,
        database=config.mysql.database,
        user=config.mysql.user,
        password=config.mysql.password,
        connect_timeout=5,
        read_timeout=5,
        write_timeout=5,
        charset="utf8mb4",
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = %s",
                (config.mysql.database,),
            )
            tables = {str(row[0]) for row in cursor.fetchall()}
    finally:
        connection.close()
except Exception:
    raise SystemExit(1)

missing = sorted(REQUIRED_TABLES - tables)
if missing:
    print("缺少 MySQL 表: " + ", ".join(missing), file=sys.stderr)
    raise SystemExit(1)
PY

printf '[INFO] 启动本地只读 Dashboard: %s/\n' "$DASHBOARD_URL"
bash "$ROOT_DIR/scripts/run_dashboard.sh" "$CONFIG_PATH" \
  --host "$DASHBOARD_HOST" --port "$DASHBOARD_PORT" \
  > "$DEMO_LOG_DIR/dashboard.log" 2>&1 &
DASHBOARD_PID=$!

if ! "$PYTHON_BIN" - "$DASHBOARD_URL/healthz" "$STARTUP_TIMEOUT" "$DASHBOARD_PID" <<'PY'
from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

url, timeout_raw, pid_raw = sys.argv[1:]
deadline = time.monotonic() + int(timeout_raw)
pid = int(pid_raw)

while time.monotonic() < deadline:
    if not Path(f"/proc/{pid}").exists():
        print("Dashboard 进程提前退出", file=sys.stderr)
        raise SystemExit(1)
    try:
        with urllib.request.urlopen(url, timeout=2) as response:
            payload = json.loads(response.read().decode("utf-8"))
        if response.status == 200 and payload.get("status") == "ok":
            raise SystemExit(0)
    except (OSError, ValueError, urllib.error.URLError):
        pass
    time.sleep(0.5)

print("等待 Dashboard /healthz 超时", file=sys.stderr)
raise SystemExit(1)
PY
then
  fail_runtime "Dashboard 未通过健康检查；请确认 MySQL 与两张 Dashboard 表可用"
fi

BASELINE_COUNTS="$("$PYTHON_BIN" - "$DASHBOARD_URL/api/dashboard" <<'PY'
from __future__ import annotations

import json
import sys
import urllib.request

with urllib.request.urlopen(sys.argv[1], timeout=5) as response:
    payload = json.loads(response.read().decode("utf-8"))
summary = payload["summary"]
print(int(summary["prediction_count"]), int(summary["completed_window_count"]))
PY
)" || fail_runtime "无法读取 Dashboard 基线快照"
read -r BASELINE_PREDICTIONS BASELINE_WINDOWS <<< "$BASELINE_COUNTS"

printf '[INFO] 启动 S5 与 S6 本地流进程（独立 demo checkpoint，latest offset）\n'
bash "$ROOT_DIR/scripts/run_stream.sh" "$CONFIG_PATH" \
  --checkpoint-path "$STREAM_CHECKPOINT_URI" \
  --starting-offsets latest \
  > "$DEMO_LOG_DIR/stream.log" 2>&1 &
STREAM_PID=$!

bash "$ROOT_DIR/scripts/run_window.sh" "$CONFIG_PATH" \
  --checkpoint-path "$WINDOW_CHECKPOINT_URI" \
  --starting-offsets latest \
  --window-duration "$WINDOW_DURATION" \
  --watermark-delay "$WATERMARK_DELAY" \
  > "$DEMO_LOG_DIR/window.log" 2>&1 &
WINDOW_PID=$!

printf '[INFO] 等待 S5/S6 流查询完成初始化（最多 %s 秒）\n' "$STARTUP_TIMEOUT"
if ! "$PYTHON_BIN" - \
  "$DEMO_LOG_DIR/stream.log" \
  "$DEMO_LOG_DIR/window.log" \
  "$STREAM_CHECKPOINT_URI" \
  "$WINDOW_CHECKPOINT_URI" \
  "$STARTUP_TIMEOUT" \
  "$STREAM_PID" \
  "$WINDOW_PID" <<'PY'
from __future__ import annotations

import sys
import time
from pathlib import Path
from urllib.parse import unquote, urlparse

(
    stream_log_raw,
    window_log_raw,
    stream_checkpoint_uri,
    window_checkpoint_uri,
    timeout_raw,
    stream_pid_raw,
    window_pid_raw,
) = sys.argv[1:]
timeout = int(timeout_raw)
pids = [("S5", int(stream_pid_raw)), ("S6", int(window_pid_raw))]
logs = [
    ("S5", Path(stream_log_raw), stream_checkpoint_uri),
    ("S6", Path(window_log_raw), window_checkpoint_uri),
]
READY_TEXT = "KafkaMicroBatchStream: Initial offsets:"


def checkpoint_has_initial_offsets(uri: str) -> bool:
    parsed = urlparse(uri)
    if parsed.scheme not in {"", "file"}:
        return False
    if parsed.scheme == "file":
        if parsed.netloc not in {"", "localhost"}:
            return False
        candidate = Path(unquote(parsed.path))
    else:
        candidate = Path(uri).expanduser()
    return (candidate / "offsets" / "0").is_file()


def read_log(path: Path) -> str:
    try:
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


deadline = time.monotonic() + timeout
pending = {name for name, _, _ in logs}
while time.monotonic() < deadline:
    for name, pid in pids:
        if not Path(f"/proc/{pid}").exists():
            print(f"{name} 流进程在查询就绪前退出", file=sys.stderr)
            raise SystemExit(1)
    for name, log_path, checkpoint_uri in logs:
        if name in pending and (
            checkpoint_has_initial_offsets(checkpoint_uri)
            or READY_TEXT in read_log(log_path)
        ):
            pending.discard(name)
    if not pending:
        raise SystemExit(0)
    time.sleep(0.5)

missing = "、".join(sorted(pending))
print(
    f"等待 {missing} 流查询完成初始化超时；请检查 Kafka 连接与 S5/S6 日志",
    file=sys.stderr,
)
raise SystemExit(1)
PY
then
  fail_runtime "S5/S6 流查询未完成初始化；请检查 Kafka 与流日志"
fi

printf '[INFO] 回放 %s 条事件，event_time 起点 %s\n' "$REPLAY_LIMIT" "$REPLAY_START_TIME"
bash "$ROOT_DIR/scripts/run_replay_producer.sh" \
  --config "$REPLAY_CONFIG_PATH" \
  --limit "$REPLAY_LIMIT" \
  --rate "$REPLAY_RATE" \
  --summary-path "$DEMO_LOG_DIR/replay_summary.json" || \
  fail_runtime "S4 回放失败"

printf '[INFO] 等待 Dashboard 观察到新预测或已完成窗口（最多 %s 秒）\n' "$INCREMENT_TIMEOUT"
"$PYTHON_BIN" - \
  "$DASHBOARD_URL/api/dashboard" \
  "$BASELINE_PREDICTIONS" \
  "$BASELINE_WINDOWS" \
  "$INCREMENT_TIMEOUT" \
  "$DASHBOARD_PID" \
  "$STREAM_PID" \
  "$WINDOW_PID" <<'PY'
from __future__ import annotations

import json
import sys
import time
import urllib.request
from pathlib import Path

url, baseline_predictions_raw, baseline_windows_raw, timeout_raw, *pid_raws = sys.argv[1:]
baseline_predictions = int(baseline_predictions_raw)
baseline_windows = int(baseline_windows_raw)
deadline = time.monotonic() + int(timeout_raw)
pids = [(name, int(raw)) for name, raw in zip(("Flask", "S5", "S6"), pid_raws)]

while time.monotonic() < deadline:
    for name, pid in pids:
        if not Path(f"/proc/{pid}").exists():
            print(f"{name} 进程提前退出", file=sys.stderr)
            raise SystemExit(1)
    try:
        with urllib.request.urlopen(url, timeout=3) as response:
            payload = json.loads(response.read().decode("utf-8"))
        summary = payload["summary"]
        predictions = int(summary["prediction_count"])
        windows = int(summary["completed_window_count"])
    except Exception:
        time.sleep(1)
        continue
    if predictions > baseline_predictions or windows > baseline_windows:
        print(
            f"observed_predictions={predictions} "
            f"observed_windows={windows} "
            f"baseline_predictions={baseline_predictions} "
            f"baseline_windows={baseline_windows}"
        )
        raise SystemExit(0)
    time.sleep(1)

print(
    "等待 Dashboard 增量超时；可能是 (application_id, model_version) 幂等键"
    "已存在，或回放事件不足以推进 Watermark/完成窗口。演示脚本未清理任何 "
    "topic、checkpoint 或 MySQL 数据。",
    file=sys.stderr,
)
raise SystemExit(1)
PY

printf '[PASS] S7 本地端到端演示通过；Dashboard URL: %s/\n' "$DASHBOARD_URL"
printf '[INFO] 脚本将只停止本轮自有的 Flask、S5、S6 进程，不触碰集群或数据资源\n'
