#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

SCRIPT="scripts/run_window.sh"
JOB="jobs/window_app.py"

[[ -s "$SCRIPT" ]] || fail "missing required file: $SCRIPT"
[[ -s "$JOB" ]] || fail "missing required file: $JOB"
[[ -x "$SCRIPT" ]] || fail "$SCRIPT must be executable"
bash -n "$SCRIPT"

help_output="$(bash "$SCRIPT" --help)" || fail "$SCRIPT --help failed"
for token in \
  "configs/local.yaml" \
  "configs/yarn.yaml" \
  "--checkpoint-path" \
  "--starting-offsets" \
  "--window-duration" \
  "--watermark-delay" \
  "--once"; do
  printf '%s\n' "$help_output" | grep -Fq -- "$token" || \
    fail "--help must mention $token"
done
printf '%s\n' "$help_output" | grep -Eqi "S6|Watermark|窗口" || \
  fail "--help must mention S6 watermark windows"

for token in \
  scripts/init_mysql.sh \
  scripts/bootstrap_jdbc.sh \
  scripts/package_src.sh \
  jobs/window_app.py \
  .venv/bin/python \
  spark-submit \
  org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  mysql-connector-j-8.4.0.jar \
  lib/kafka/ivy \
  spark.jars.ivy \
  spark.sql.session.timeZone \
  Asia/Shanghai \
  CREDIT_DEFAULT_PROJECT_ROOT \
  PYTHONPATH \
  PYSPARK_PYTHON \
  PYSPARK_DRIVER_PYTHON \
  s6-watermark-windows \
  --checkpoint-path \
  --starting-offsets \
  --window-duration \
  --watermark-delay \
  --once; do
  grep -Fq -- "$token" "$SCRIPT" || \
    fail "run_window.sh missing required token: $token"
done

init_line="$(grep -nF 'bash "$ROOT_DIR/scripts/init_mysql.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
jdbc_line="$(grep -nF 'bash "$ROOT_DIR/scripts/bootstrap_jdbc.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
package_line="$(grep -nF 'bash "$ROOT_DIR/scripts/package_src.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
submit_line="$(grep -nF 'exec spark-submit' "$SCRIPT" | head -1 | cut -d: -f1)"
[[ -n "$init_line" && -n "$jdbc_line" && -n "$package_line" && -n "$submit_line" ]] || \
  fail "run_window.sh missing initialization or spark-submit sequence"
(( init_line < jdbc_line && jdbc_line < package_line && package_line < submit_line )) || \
  fail "run_window.sh must initialize MySQL, JDBC, source package, then submit Spark"

if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD|KAFKA_PASSWORD|SASL_PASSWORD' "$SCRIPT"; then
  fail "run_window.sh must not enable tracing or reference password variables"
fi
if grep -Eq -- '--delete|--alter|rm[[:space:]]+-rf' "$SCRIPT"; then
  fail "run_window.sh must not delete or reset Kafka topics or checkpoints"
fi

stub_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir"' EXIT
for command_name in mysql spark-submit; do
  cat > "$stub_dir/$command_name" <<'STUB'
#!/usr/bin/env bash
touch "${S6_TEST_MARKER:-/tmp/s6-unexpected-command}"
exit 99
STUB
  chmod +x "$stub_dir/$command_name"
done
export S6_TEST_MARKER="$stub_dir/unexpected-command"

PATH="$stub_dir:$PATH" bash "$SCRIPT" --help >/dev/null 2>&1 || \
  fail "--help must exit 0"
[[ ! -e "$S6_TEST_MARKER" ]] || fail "--help must not invoke mysql or spark-submit"

existing_checkpoint_file="$stub_dir/checkpoint-file"
printf 'not a directory\n' > "$existing_checkpoint_file"

set +e
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/does-not-exist.yaml --once >/dev/null 2>&1
missing_config_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --starting-offsets middle >/dev/null 2>&1
invalid_offsets_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --window-duration "5 fortnights" >/dev/null 2>&1
invalid_window_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --watermark-delay "0 seconds" >/dev/null 2>&1
invalid_watermark_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --checkpoint-path "$existing_checkpoint_file" --once >/dev/null 2>&1
existing_checkpoint_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --unknown-option >/dev/null 2>&1
unknown_option_status=$?
set -e
[[ "$missing_config_status" -eq 2 ]] || \
  fail "missing config must exit 2, got $missing_config_status"
[[ "$invalid_offsets_status" -eq 2 ]] || \
  fail "invalid starting offsets must exit 2, got $invalid_offsets_status"
[[ "$invalid_window_status" -eq 2 ]] || \
  fail "invalid window duration must exit 2, got $invalid_window_status"
[[ "$invalid_watermark_status" -eq 2 ]] || \
  fail "invalid watermark delay must exit 2, got $invalid_watermark_status"
[[ "$existing_checkpoint_status" -eq 2 ]] || \
  fail "existing checkpoint file must exit 2, got $existing_checkpoint_status"
[[ "$unknown_option_status" -eq 2 ]] || \
  fail "unknown job option must exit 2, got $unknown_option_status"
[[ ! -e "$S6_TEST_MARKER" ]] || \
  fail "argument validation failure must not invoke mysql or spark-submit"

for token in \
  "scripts/run_window.sh" \
  "configs/local.yaml" \
  "configs/yarn.yaml" \
  "--once" \
  "--window-duration" \
  "--watermark-delay" \
  "10 seconds" \
  "20 seconds" \
  "Watermark" \
  "checkpoint" \
  "numRowsDroppedByWatermark" \
  "stream_window_metrics" \
  "stream_window_metrics_stage"; do
  grep -Fq -- "$token" README.md || \
    fail "README.md missing required S6 reference: $token"
done

printf '[PASS] S6 shell and README contracts\n'
