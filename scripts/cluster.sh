#!/usr/bin/env bash
# Local single-node cluster lifecycle for the Give Me Some Credit project.
# S0 scope: start/status/stop infrastructure only. It does not create Kafka
# topics, MySQL business tables, or Spark jobs.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$ROOT_DIR/.env"
COMMAND="${1:-help}"
RUN_LOG=""

usage() {
  cat <<'USAGE'
用法: scripts/cluster.sh <command>

命令:
  start   启动 HDFS、YARN、ZooKeeper、Kafka 和 MySQL，并执行健康检查
  status  只读检查 HDFS、YARN、ZooKeeper、Kafka 和 MySQL
  stop    按依赖逆序停止 Kafka、ZooKeeper、YARN、HDFS 和 MySQL
  help    显示本帮助

说明:
  - 本地连接参数从仓库根目录的 .env 读取；
  - start/stop 是幂等的，已经运行或停止的组件会跳过；
  - 日志写入 CLUSTER_LOG_DIR，默认 logs/cluster；
  - S0 不创建 Kafka topic、MySQL 业务库或业务表。
USAGE
}

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  if [[ -n "$RUN_LOG" ]]; then
    printf '[INFO] 最近日志: %s\n' "$RUN_LOG" >&2
  fi
  exit 1
}

log() {
  printf '[INFO] %s\n' "$*"
}

ok() {
  printf '[OK] %s\n' "$*"
}

warn() {
  printf '[WARN] %s\n' "$*" >&2
}

load_env() {
  [[ -f "$ENV_FILE" ]] || fail "缺少 $ENV_FILE；请先从 .env.example 创建本地 .env"
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a

  MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
  MYSQL_PORT="${MYSQL_PORT:-3306}"
  MYSQL_USER="${MYSQL_USER:-root}"
  MYSQL_PASSWORD="${MYSQL_PASSWORD:-}"
  KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}"
  KAFKA_START_ATTEMPTS="${KAFKA_START_ATTEMPTS:-3}"
  KAFKA_READY_TIMEOUT="${KAFKA_READY_TIMEOUT:-60}"
  KAFKA_RETRY_DELAY="${KAFKA_RETRY_DELAY:-20}"
  HDFS_TRAINING_PATH="${HDFS_TRAINING_PATH:-hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv}"
  CLUSTER_LOG_DIR="${CLUSTER_LOG_DIR:-logs/cluster}"
  HADOOP_HOME="${HADOOP_HOME:-/usr/local/hadoop}"
  SPARK_HOME="${SPARK_HOME:-/opt/spark}"
  KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
  export MYSQL_HOST MYSQL_PORT MYSQL_USER MYSQL_PASSWORD
  export KAFKA_BOOTSTRAP_SERVERS KAFKA_START_ATTEMPTS KAFKA_READY_TIMEOUT KAFKA_RETRY_DELAY
  export HDFS_TRAINING_PATH
  export HADOOP_HOME SPARK_HOME KAFKA_HOME

  case "$CLUSTER_LOG_DIR" in
    /*) ;;
    *) CLUSTER_LOG_DIR="$ROOT_DIR/$CLUSTER_LOG_DIR" ;;
  esac
  mkdir -p "$CLUSTER_LOG_DIR"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "缺少命令: $1"
}

preflight() {
  local command_name
  for command_name in java python3 spark-submit hdfs yarn ss setsid; do
    require_command "$command_name"
  done
  [[ -x "$HADOOP_HOME/sbin/start-dfs.sh" ]] || fail "缺少 HADOOP_HOME 启动脚本: $HADOOP_HOME/sbin/start-dfs.sh"
  [[ -x "$HADOOP_HOME/sbin/start-yarn.sh" ]] || fail "缺少 HADOOP_HOME 启动脚本: $HADOOP_HOME/sbin/start-yarn.sh"
  [[ -x "$KAFKA_HOME/bin/zookeeper-server-start.sh" ]] || fail "缺少 Kafka ZooKeeper 启动脚本"
  [[ -x "$KAFKA_HOME/bin/kafka-server-start.sh" ]] || fail "缺少 Kafka 启动脚本"
  require_command mysql
  require_command systemctl
}

port_listening() {
  local port="$1"
  local output
  output="$(ss -H -ltn "sport = :${port}" 2>/dev/null || true)"
  [[ -n "$output" ]]
}

java_process_running() {
  local pattern="$1"
  local output
  output="$(jps -l 2>/dev/null || true)"
  [[ "$output" == *"$pattern"* ]]
}

hdfs_ready() {
  port_listening 9000 && java_process_running NameNode && java_process_running DataNode
}

yarn_ready() {
  port_listening 8032 && java_process_running ResourceManager && java_process_running NodeManager
}

zookeeper_ready() {
  port_listening 2181 && java_process_running QuorumPeerMain
}

kafka_ready() {
  port_listening 9092 && java_process_running kafka.Kafka
}

mysql_ready() {
  port_listening "${MYSQL_PORT}"
}

mysql_authenticated() {
  [[ -n "$MYSQL_PASSWORD" ]] || return 1
  MYSQL_PWD="$MYSQL_PASSWORD" mysql \
    --protocol=TCP \
    --host="$MYSQL_HOST" \
    --port="$MYSQL_PORT" \
    --user="$MYSQL_USER" \
    --connect-timeout=5 \
    --batch --skip-column-names \
    --execute='SELECT 1' >/dev/null 2>&1
}

run_logged() {
  local name="$1"
  shift
  local timestamp
  timestamp="$(date '+%Y%m%d-%H%M%S')"
  RUN_LOG="$CLUSTER_LOG_DIR/${name}-${timestamp}.log"
  log "执行 $*；日志: $RUN_LOG"
  if ! "$@" >>"$RUN_LOG" 2>&1; then
    fail "$name 启动命令失败"
  fi
}

wait_for() {
  local label="$1"
  local timeout_seconds="$2"
  shift 2
  local started_at="$SECONDS"
  while ! "$@"; do
    if (( SECONDS - started_at >= timeout_seconds )); then
      fail "$label 在 ${timeout_seconds}s 内未就绪"
    fi
    sleep 2
  done
}

wait_for_attempt() {
  local label="$1"
  local timeout_seconds="$2"
  shift 2
  local started_at="$SECONDS"
  while ! "$@"; do
    if (( SECONDS - started_at >= timeout_seconds )); then
      warn "$label 在 ${timeout_seconds}s 内未就绪"
      return 1
    fi
    sleep 2
  done
}

wait_for_port() {
  local label="$1"
  local port="$2"
  local timeout_seconds="$3"
  wait_for "$label" "$timeout_seconds" bash -c "[[ -n \"\$(ss -H -ltn 'sport = :${port}' 2>/dev/null)\" ]]"
}

start_mysql_service() {
  if mysql_ready; then
    ok "MySQL 已在运行（端口 ${MYSQL_PORT}）"
    return
  fi
  log "启动 MySQL 服务"
  if [[ "$(id -u)" -eq 0 ]]; then
    run_logged mysql systemctl start mysql
  elif sudo -n true >/dev/null 2>&1; then
    run_logged mysql sudo -n systemctl start mysql
  else
    # In an interactive terminal sudo can prompt for the local password.
    run_logged mysql sudo systemctl start mysql
  fi
  wait_for_port "MySQL" "$MYSQL_PORT" 60
  ok "MySQL 已启动（端口 ${MYSQL_PORT}）"
}

start_hdfs() {
  if hdfs_ready; then
    ok "HDFS 已在运行"
    return
  fi
  log "启动 HDFS"
  run_logged hdfs "$HADOOP_HOME/sbin/start-dfs.sh"
  wait_for "HDFS" 90 hdfs_ready
  wait_for "HDFS 文件系统" 60 bash -c "hdfs dfsadmin -report >/dev/null 2>&1"
  ok "HDFS 已就绪"
}

start_yarn() {
  if yarn_ready; then
    ok "YARN 已在运行"
    return
  fi
  log "启动 YARN"
  run_logged yarn setsid -f "$HADOOP_HOME/sbin/start-yarn.sh"
  wait_for "YARN" 90 yarn_ready
  wait_for "YARN NodeManager" 60 bash -c "yarn node -list 2>/dev/null | grep -q RUNNING"
  ok "YARN 已就绪"
}

start_zookeeper() {
  if zookeeper_ready; then
    ok "ZooKeeper 已在运行"
    return
  fi
  log "启动 ZooKeeper"
  run_logged zookeeper setsid -f "$KAFKA_HOME/bin/zookeeper-server-start.sh" -daemon "$KAFKA_HOME/config/zookeeper.properties"
  wait_for "ZooKeeper" 60 zookeeper_ready
  ok "ZooKeeper 已就绪"
}

start_kafka() {
  if kafka_ready; then
    ok "Kafka 已在运行"
    return
  fi

  local attempt
  for ((attempt = 1; attempt <= KAFKA_START_ATTEMPTS; attempt++)); do
    log "启动 Kafka（尝试 ${attempt}/${KAFKA_START_ATTEMPTS}）"
    run_logged "kafka-${attempt}" setsid -f "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/server.properties"

    if wait_for_attempt "Kafka" "$KAFKA_READY_TIMEOUT" kafka_ready; then
      if wait_for_attempt "Kafka broker" 60 bash -c "kafka-topics.sh --bootstrap-server '$KAFKA_BOOTSTRAP_SERVERS' --list >/dev/null 2>&1"; then
        ok "Kafka 已就绪（不创建 topic）"
        return
      fi
    fi

    if java_process_running kafka.Kafka; then
      fail "Kafka 进程存在但 broker 未就绪；请查看 $KAFKA_HOME/logs/kafkaServer.out"
    fi

    if (( attempt < KAFKA_START_ATTEMPTS )); then
      warn "Kafka 启动未成功，等待 ${KAFKA_RETRY_DELAY}s 后重试（可能是 ZooKeeper 中旧 broker 临时节点尚未过期）"
      sleep "$KAFKA_RETRY_DELAY"
    fi
  done

  fail "Kafka 在 ${KAFKA_START_ATTEMPTS} 次启动尝试后仍未就绪；请检查 $KAFKA_HOME/logs/kafkaServer.out 和 ZooKeeper 状态"
}

start_all() {
  load_env
  preflight
  start_hdfs
  start_yarn
  start_zookeeper
  start_kafka
  start_mysql_service
  printf '\n'
  status_all
}

stop_if_running() {
  local label="$1"
  shift
  if "$@"; then
    return
  fi
  log "$label 当前未运行，跳过"
}

stop_kafka() {
  if ! kafka_ready; then
    log "Kafka 当前未运行，跳过"
    return
  fi
  log "停止 Kafka"
  run_logged kafka-stop "$KAFKA_HOME/bin/kafka-server-stop.sh" || true
  wait_for "Kafka 停止" 60 bash -c "! ss -H -ltn 'sport = :9092' 2>/dev/null | grep -q ." || true
}

stop_zookeeper() {
  if ! zookeeper_ready; then
    log "ZooKeeper 当前未运行，跳过"
    return
  fi
  log "停止 ZooKeeper"
  run_logged zookeeper-stop "$KAFKA_HOME/bin/zookeeper-server-stop.sh" || true
  wait_for "ZooKeeper 停止" 60 bash -c "! ss -H -ltn 'sport = :2181' 2>/dev/null | grep -q ." || true
}

stop_yarn() {
  if ! yarn_ready; then
    log "YARN 当前未运行，跳过"
    return
  fi
  log "停止 YARN"
  run_logged yarn-stop "$HADOOP_HOME/sbin/stop-yarn.sh"
  wait_for "YARN 停止" 60 bash -c "! ss -H -ltn 'sport = :8032' 2>/dev/null | grep -q ." || true
}

stop_hdfs() {
  if ! hdfs_ready; then
    log "HDFS 当前未运行，跳过"
    return
  fi
  log "停止 HDFS"
  run_logged hdfs-stop "$HADOOP_HOME/sbin/stop-dfs.sh"
  wait_for "HDFS 停止" 60 bash -c "! ss -H -ltn 'sport = :9000' 2>/dev/null | grep -q ." || true
}

stop_mysql_service() {
  if ! mysql_ready; then
    log "MySQL 当前未运行，跳过"
    return
  fi
  log "停止 MySQL 服务"
  if [[ "$(id -u)" -eq 0 ]]; then
    run_logged mysql-stop systemctl stop mysql
  elif sudo -n true >/dev/null 2>&1; then
    run_logged mysql-stop sudo -n systemctl stop mysql
  else
    run_logged mysql-stop sudo systemctl stop mysql
  fi
  wait_for "MySQL 停止" 60 bash -c "! ss -H -ltn 'sport = :${MYSQL_PORT}' 2>/dev/null | grep -q ."
}

stop_all() {
  load_env
  preflight
  stop_kafka
  stop_zookeeper
  stop_yarn
  stop_hdfs
  stop_mysql_service
  printf '\n'
  status_all || true
}

status_all() {
  local failed=0
  printf '\n===== Cluster Status =====\n'

  if hdfs_ready && hdfs dfs -test -e "$HDFS_TRAINING_PATH" >/dev/null 2>&1; then
    ok "HDFS"
  else
    warn "HDFS"
    failed=1
  fi

  if yarn_ready && yarn node -list 2>/dev/null | grep -q RUNNING; then
    ok "YARN"
  else
    warn "YARN"
    failed=1
  fi

  if zookeeper_ready; then
    ok "ZooKeeper"
  else
    warn "ZooKeeper"
    failed=1
  fi

  if kafka_ready && kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list >/dev/null 2>&1; then
    ok "Kafka"
  else
    warn "Kafka"
    failed=1
  fi

  if mysql_ready && mysql_authenticated; then
    ok "MySQL（已使用 .env 账号完成只读 SELECT 1）"
  else
    warn "MySQL（端口未就绪或 .env 账号认证失败）"
    failed=1
  fi

  printf '===========================\n'
  return "$failed"
}

case "$COMMAND" in
  start) load_env; preflight; start_all ;;
  status) load_env; preflight; status_all ;;
  stop) load_env; preflight; stop_all ;;
  help|-h|--help) usage ;;
  *) usage >&2; exit 2 ;;
esac
