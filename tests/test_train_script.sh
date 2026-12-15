#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

SCRIPT="scripts/run_train.sh"
JOB="jobs/train_model.py"
JDBC_JAR="lib/jdbc/mysql-connector-j-8.4.0.jar"

[[ -s "$SCRIPT" ]] || fail "missing required file: $SCRIPT"
[[ -s "$JOB" ]] || fail "missing required file: $JOB"
[[ -x "$SCRIPT" ]] || fail "$SCRIPT must be executable"
bash -n "$SCRIPT"

for token in \
  scripts/init_mysql.sh \
  scripts/bootstrap_jdbc.sh \
  scripts/package_src.sh \
  jobs/train_model.py \
  spark-submit \
  CREDIT_DEFAULT_PROJECT_ROOT \
  PYTHONPATH \
  PYSPARK_PYTHON \
  PYSPARK_DRIVER_PYTHON \
  s3-model-training \
  mysql-connector-j-8.4.0.jar; do
  grep -Fq "$token" "$SCRIPT" || fail "run_train.sh missing required token: $token"
done

if grep -Eq 'set[[:space:]]+-x|echo[[:space:]].*MYSQL_PASSWORD|printf[[:space:]].*MYSQL_PASSWORD|mysql[[:space:]].*-p' "$SCRIPT"; then
  fail "run_train.sh may expose the MySQL password"
fi

help_output="$(bash "$SCRIPT" --help)" || fail "run_train.sh --help failed"
printf '%s\n' "$help_output" | grep -Fq "用法:" || fail "--help output missing usage"
printf '%s\n' "$help_output" | grep -Fq "configs/local.yaml" || fail "--help missing local config"
printf '%s\n' "$help_output" | grep -Fq "configs/yarn.yaml" || fail "--help missing yarn config"

set +e
bash "$SCRIPT" configs/does-not-exist.yaml >/dev/null 2>&1
missing_config_status=$?
bash "$SCRIPT" configs/local.yaml configs/yarn.yaml >/dev/null 2>&1
too_many_status=$?
set -e
[[ "$missing_config_status" -eq 2 ]] || fail "missing config must exit 2, got $missing_config_status"
[[ "$too_many_status" -eq 2 ]] || fail "too many arguments must exit 2, got $too_many_status"

printf '[PASS] run_train.sh contract and argument validation\n'
