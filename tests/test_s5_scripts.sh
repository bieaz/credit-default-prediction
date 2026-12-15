#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

SCRIPT="scripts/run_stream.sh"
JOB="jobs/streaming_app.py"
JDBC_JAR="lib/jdbc/mysql-connector-j-8.4.0.jar"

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
  "--once"; do
  printf '%s\n' "$help_output" | grep -Fq -- "$token" || \
    fail "--help must mention $token"
done
printf '%s\n' "$help_output" | grep -Eqi "S5|在线推理" || \
  fail "--help must mention S5 online inference"

for token in \
  scripts/init_mysql.sh \
  scripts/bootstrap_jdbc.sh \
  scripts/package_src.sh \
  jobs/streaming_app.py \
  .venv/bin/python \
  spark-submit \
  org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  mysql-connector-j-8.4.0.jar \
  lib/kafka/ivy \
  spark.jars.ivy \
  CREDIT_DEFAULT_PROJECT_ROOT \
  PYTHONPATH \
  PYSPARK_PYTHON \
  PYSPARK_DRIVER_PYTHON \
  s5-online-inference \
  --checkpoint-path \
  --starting-offsets \
  --once; do
  grep -Fq -- "$token" "$SCRIPT" || \
    fail "run_stream.sh missing required token: $token"
done

init_line="$(grep -nF 'bash "$ROOT_DIR/scripts/init_mysql.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
jdbc_line="$(grep -nF 'bash "$ROOT_DIR/scripts/bootstrap_jdbc.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
package_line="$(grep -nF 'bash "$ROOT_DIR/scripts/package_src.sh"' "$SCRIPT" | head -1 | cut -d: -f1)"
submit_line="$(grep -nF 'exec spark-submit' "$SCRIPT" | head -1 | cut -d: -f1)"
[[ -n "$init_line" && -n "$jdbc_line" && -n "$package_line" && -n "$submit_line" ]] || \
  fail "run_stream.sh missing initialization or spark-submit sequence"
(( init_line < jdbc_line && jdbc_line < package_line && package_line < submit_line )) || \
  fail "run_stream.sh must initialize MySQL, JDBC, source package, then submit Spark"

if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD|KAFKA_PASSWORD|SASL_PASSWORD' "$SCRIPT"; then
  fail "run_stream.sh must not enable tracing or reference password variables"
fi
if grep -Eq -- '--delete|--alter|rm[[:space:]]+-rf' "$SCRIPT"; then
  fail "run_stream.sh must not delete or reset Kafka topics or checkpoints"
fi

stub_dir="$(mktemp -d)"
trap 'rm -rf "$stub_dir"' EXIT
for command_name in mysql spark-submit; do
  cat > "$stub_dir/$command_name" <<'STUB'
#!/usr/bin/env bash
touch "${S5_TEST_MARKER:-/tmp/s5-unexpected-command}"
exit 99
STUB
  chmod +x "$stub_dir/$command_name"
done
export S5_TEST_MARKER="$stub_dir/unexpected-command"

PATH="$stub_dir:$PATH" bash "$SCRIPT" --help >/dev/null 2>&1 || \
  fail "--help must exit 0"
[[ ! -e "$S5_TEST_MARKER" ]] || fail "--help must not invoke mysql or spark-submit"

set +e
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/does-not-exist.yaml --once >/dev/null 2>&1
missing_config_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --starting-offsets middle >/dev/null 2>&1
invalid_offsets_status=$?
PATH="$stub_dir:$PATH" bash "$SCRIPT" configs/local.yaml --unknown-option >/dev/null 2>&1
unknown_option_status=$?
set -e
[[ "$missing_config_status" -eq 2 ]] || \
  fail "missing config must exit 2, got $missing_config_status"
[[ "$invalid_offsets_status" -eq 2 ]] || \
  fail "invalid starting offsets must exit 2, got $invalid_offsets_status"
[[ "$unknown_option_status" -eq 2 ]] || \
  fail "unknown job option must exit 2, got $unknown_option_status"
[[ ! -e "$S5_TEST_MARKER" ]] || \
  fail "argument validation failure must not invoke mysql or spark-submit"

for token in \
  "scripts/run_stream.sh" \
  "configs/local.yaml" \
  "configs/yarn.yaml" \
  "--once" \
  "checkpoint" \
  "stream_predictions_stage"; do
  grep -Fq -- "$token" README.md || \
    fail "README.md missing required S5 reference: $token"
done

printf '[PASS] S5 shell and README contracts\n'
