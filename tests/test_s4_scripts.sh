#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

SMOKE_SCRIPT="scripts/run_kafka_smoke.sh"
SMOKE_JOB="jobs/kafka_connector_smoke.py"

[[ -s "$SMOKE_SCRIPT" ]] || fail "missing required file: $SMOKE_SCRIPT"
[[ -s "$SMOKE_JOB" ]] || fail "missing required file: $SMOKE_JOB"
[[ -x "$SMOKE_SCRIPT" ]] || fail "$SMOKE_SCRIPT must be executable"
bash -n "$SMOKE_SCRIPT"

help_output="$(bash "$SMOKE_SCRIPT" --help)" || fail "$SMOKE_SCRIPT --help failed"
printf '%s\n' "$help_output" | grep -Fq "YARN" || fail "--help must mention YARN"
printf '%s\n' "$help_output" | grep -Fq "configs/yarn.yaml" || fail "--help must mention configs/yarn.yaml"

for token in \
  --master\ yarn \
  spark-sql-kafka-0-10_2.12:3.5.1 \
  spark.jars.ivy \
  jobs/kafka_connector_smoke.py \
  --packages; do
  grep -Fq -- "$token" "$SMOKE_SCRIPT" || fail "run_kafka_smoke.sh missing required token: $token"
done

if grep -Fq "local[" "$SMOKE_SCRIPT"; then
  fail "run_kafka_smoke.sh must not use a local master"
fi
if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD' "$SMOKE_SCRIPT"; then
  fail "run_kafka_smoke.sh must not enable tracing or expose MYSQL_PASSWORD"
fi


REPLAY_SCRIPT="scripts/run_replay_producer.sh"
[[ -s "$REPLAY_SCRIPT" ]] || fail "missing required file: $REPLAY_SCRIPT"
[[ -x "$REPLAY_SCRIPT" ]] || fail "$REPLAY_SCRIPT must be executable"
bash -n "$REPLAY_SCRIPT"

replay_help="$(bash "$REPLAY_SCRIPT" --help)" || fail "$REPLAY_SCRIPT --help failed"
for option in \
  --config \
  --input-path \
  --bootstrap-servers \
  --topic \
  --rate \
  --limit \
  --loop \
  --seed \
  --summary-path; do
  printf '%s\n' "$replay_help" | grep -Fq -- "$option" || \
    fail "--help must list $option"
done

for token in \
  CREDIT_DEFAULT_PROJECT_ROOT \
  PYTHONPATH \
  .venv/bin/python \
  jobs/replay_producer.py; do
  grep -Fq -- "$token" "$REPLAY_SCRIPT" || \
    fail "run_replay_producer.sh missing required token: $token"
done

if grep -Eq 'set[[:space:]]+-x|MYSQL_PASSWORD' "$REPLAY_SCRIPT"; then
  fail "run_replay_producer.sh must not enable tracing or expose MYSQL_PASSWORD"
fi


INIT_SCRIPT="scripts/init_kafka_topics.sh"
[[ -s "$INIT_SCRIPT" ]] || fail "missing required file: $INIT_SCRIPT"
[[ -x "$INIT_SCRIPT" ]] || fail "$INIT_SCRIPT must be executable"
bash -n "$INIT_SCRIPT"

init_help="$(bash "$INIT_SCRIPT" --help)" || fail "$INIT_SCRIPT --help failed"
printf '%s\n' "$init_help" | grep -Fq "configs/local.yaml" || \
  fail "--help must mention configs/local.yaml"
printf '%s\n' "$init_help" | grep -Fq "configs/yarn.yaml" || \
  fail "--help must mention configs/yarn.yaml"

for token in \
  kafka-topics.sh \
  --if-not-exists \
  --bootstrap-server \
  .venv/bin/python \
  load_config; do
  grep -Fq -- "$token" "$INIT_SCRIPT" || \
    fail "init_kafka_topics.sh missing required token: $token"
done

for topic in \
  credit_applications \
  credit_predictions \
  credit_applications_smoke; do
  grep -Fwq -- "$topic" "$INIT_SCRIPT" || \
    fail "init_kafka_topics.sh missing required topic: $topic"
done

if grep -Eq -- '--delete|--alter|rm[[:space:]]+-rf|set[[:space:]]+-x' "$INIT_SCRIPT"; then
  fail "init_kafka_topics.sh must not delete/alter topics or enable tracing"
fi
if grep -Eq 'MYSQL_PASSWORD|KAFKA_PASSWORD|SASL_PASSWORD' "$INIT_SCRIPT"; then
  fail "init_kafka_topics.sh must not reference password variables"
fi

for token in \
  init_kafka_topics.sh \
  run_replay_producer.sh \
  run_kafka_smoke.sh; do
  grep -Fq -- "$token" README.md || \
    fail "README.md missing required S4 command reference: $token"
done

printf '[PASS] S4 shell contracts\n'
