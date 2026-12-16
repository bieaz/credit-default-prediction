#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

DASHBOARD_SCRIPT="scripts/run_dashboard.sh"
DEMO_SCRIPT="scripts/run_e2e_demo.sh"

[[ -s "$DASHBOARD_SCRIPT" ]] || fail "missing required file: $DASHBOARD_SCRIPT"
[[ -s "$DEMO_SCRIPT" ]] || fail "missing required file: $DEMO_SCRIPT"
[[ -x "$DASHBOARD_SCRIPT" ]] || fail "$DASHBOARD_SCRIPT must be executable"
[[ -x "$DEMO_SCRIPT" ]] || fail "$DEMO_SCRIPT must be executable"
bash -n "$DASHBOARD_SCRIPT" "$DEMO_SCRIPT"

dashboard_help="$(bash "$DASHBOARD_SCRIPT" --help)" || \
  fail "$DASHBOARD_SCRIPT --help failed"
for token in \
  "configs/local.yaml" \
  "--host" \
  "--port" \
  "只读" \
  "不启动 Spark"; do
  printf '%s\n' "$dashboard_help" | grep -Fq -- "$token" || \
    fail "dashboard --help must mention: $token"
done

for token in \
  dashboard.app \
  .venv/bin/python \
  CREDIT_DEFAULT_PROJECT_ROOT \
  PYTHONPATH \
  --config \
  --host \
  --port; do
  grep -Fq -- "$token" "$DASHBOARD_SCRIPT" || \
    fail "run_dashboard.sh missing required token: $token"
done

if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD|KAFKA_PASSWORD|SASL_PASSWORD' \
  "$DASHBOARD_SCRIPT"; then
  fail "run_dashboard.sh must not enable tracing or reference password variables"
fi
if grep -Eq 'spark-submit|pyspark|run_stream\.sh|run_window\.sh|init_mysql\.sh|--delete|rm[[:space:]]+-rf' \
  "$DASHBOARD_SCRIPT"; then
  fail "run_dashboard.sh must remain a read-only web-only entrypoint"
fi

set +e
bash "$DASHBOARD_SCRIPT" configs/does-not-exist.yaml >/dev/null 2>&1
dashboard_missing_config=$?
bash "$DASHBOARD_SCRIPT" configs/local.yaml --port 0 >/dev/null 2>&1
dashboard_invalid_port=$?
bash "$DASHBOARD_SCRIPT" configs/local.yaml --unknown-option >/dev/null 2>&1
dashboard_unknown_option=$?
set -e
[[ "$dashboard_missing_config" -eq 2 ]] || \
  fail "dashboard missing config must exit 2, got $dashboard_missing_config"
[[ "$dashboard_invalid_port" -eq 2 ]] || \
  fail "dashboard invalid port must exit 2, got $dashboard_invalid_port"
[[ "$dashboard_unknown_option" -eq 2 ]] || \
  fail "dashboard unknown option must exit 2, got $dashboard_unknown_option"

demo_help="$(bash "$DEMO_SCRIPT" --help)" || \
  fail "$DEMO_SCRIPT --help failed"
for token in \
  "configs/local.yaml" \
  "--replay-limit" \
  "--replay-rate" \
  "--replay-start-time" \
  "--stream-checkpoint" \
  "--window-checkpoint" \
  "--window-duration" \
  "--watermark-delay" \
  "--startup-timeout" \
  "--increment-timeout" \
  "流查询" \
  "local"; do
  printf '%s\n' "$demo_help" | grep -Fq -- "$token" || \
    fail "demo --help must mention: $token"
done

for token in \
  scripts/run_dashboard.sh \
  scripts/run_stream.sh \
  scripts/run_window.sh \
  scripts/run_replay_producer.sh \
  --starting-offsets \
  latest \
  --checkpoint-path \
  /healthz \
  /api/dashboard \
  stream_predictions \
  stream_window_metrics \
  DASHBOARD_PID \
  STREAM_PID \
  WINDOW_PID \
  as_uri\(\) \
  STREAM_CHECKPOINT_URI \
  WINDOW_CHECKPOINT_URI \
  "KafkaMicroBatchStream: Initial offsets:" \
  "checkpoint_has_initial_offsets"; do
  grep -Fq -- "$token" "$DEMO_SCRIPT" || \
    fail "run_e2e_demo.sh missing required token: $token"
done

readiness_line="$(
  grep -nF 'KafkaMicroBatchStream: Initial offsets:' "$DEMO_SCRIPT" | head -n 1 | cut -d: -f1
)"
producer_line="$(
  grep -nF 'scripts/run_replay_producer.sh' "$DEMO_SCRIPT" | head -n 1 | cut -d: -f1
)"
[[ -n "$readiness_line" && -n "$producer_line" && "$readiness_line" -lt "$producer_line" ]] || \
  fail "run_e2e_demo.sh must wait for stream query readiness before replay"

if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD|KAFKA_PASSWORD|SASL_PASSWORD' \
  "$DEMO_SCRIPT"; then
  fail "run_e2e_demo.sh must not enable tracing or reference password variables"
fi
if grep -Eq 'cluster\.sh[[:space:]]+stop|pkill|killall|--delete|rm[[:space:]]+-rf|init_kafka_topics\.sh' \
  "$DEMO_SCRIPT"; then
  fail "run_e2e_demo.sh must not stop the cluster or delete/reset shared resources"
fi

stub_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir"' EXIT
for command_name in spark-submit mysql kafka-topics.sh; do
  cat > "$stub_dir/$command_name" <<'STUB'
#!/usr/bin/env bash
touch "${S7_TEST_MARKER:-/tmp/s7-unexpected-command}"
exit 99
STUB
  chmod +x "$stub_dir/$command_name"
done
export S7_TEST_MARKER="$stub_dir/unexpected-command"

set +e
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/does-not-exist.yaml >/dev/null 2>&1
demo_missing_config=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/yarn.yaml >/dev/null 2>&1
demo_yarn_config=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --replay-limit 0 >/dev/null 2>&1
demo_invalid_limit=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --replay-rate -1 >/dev/null 2>&1
demo_invalid_rate=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --replay-start-time "not-a-date" >/dev/null 2>&1
demo_invalid_start=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --window-duration "5 fortnights" >/dev/null 2>&1
demo_invalid_window=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --watermark-delay "0 seconds" >/dev/null 2>&1
demo_invalid_watermark=$?
PATH="$stub_dir:$PATH" bash "$DEMO_SCRIPT" configs/local.yaml --unknown-option >/dev/null 2>&1
demo_unknown_option=$?
set -e

[[ "$demo_missing_config" -eq 2 ]] || \
  fail "demo missing config must exit 2, got $demo_missing_config"
[[ "$demo_yarn_config" -eq 2 ]] || \
  fail "demo YARN config must exit 2, got $demo_yarn_config"
[[ "$demo_invalid_limit" -eq 2 ]] || \
  fail "demo invalid replay limit must exit 2, got $demo_invalid_limit"
[[ "$demo_invalid_rate" -eq 2 ]] || \
  fail "demo invalid replay rate must exit 2, got $demo_invalid_rate"
[[ "$demo_invalid_start" -eq 2 ]] || \
  fail "demo invalid replay start time must exit 2, got $demo_invalid_start"
[[ "$demo_invalid_window" -eq 2 ]] || \
  fail "demo invalid window duration must exit 2, got $demo_invalid_window"
[[ "$demo_invalid_watermark" -eq 2 ]] || \
  fail "demo invalid watermark delay must exit 2, got $demo_invalid_watermark"
[[ "$demo_unknown_option" -eq 2 ]] || \
  fail "demo unknown option must exit 2, got $demo_unknown_option"
[[ ! -e "$S7_TEST_MARKER" ]] || \
  fail "argument validation failure must not invoke Spark, MySQL, or Kafka tools"

for token in \
  scripts/run_dashboard.sh \
  scripts/run_e2e_demo.sh \
  "http://127.0.0.1:8050" \
  --replay-limit \
  --replay-start-time \
  --stream-checkpoint \
  --window-checkpoint \
  --window-duration \
  --watermark-delay \
  /healthz \
  /api/dashboard \
  "run_stream.sh configs/yarn.yaml --once" \
  "run_window.sh configs/yarn.yaml --once" \
  checkpoint \
  "无增量" \
  "重启" \
  "S7" \
  "YARN"; do
  grep -Fq -- "$token" README.md || \
    fail "README.md missing required S7 reference: $token"
done

printf '[PASS] S7 shell and README contracts\n'
