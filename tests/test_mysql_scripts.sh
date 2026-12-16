#!/usr/bin/env bash
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

fail() {
  printf '[FAIL] %s\n' "$*" >&2
  exit 1
}

required_files=(
  "sql/schema.sql"
  "scripts/init_mysql.sh"
  "scripts/bootstrap_jdbc.sh"
)
for path in "${required_files[@]}"; do
  [[ -s "$path" ]] || fail "missing required file: $path"
done
[[ -e lib/jdbc/.gitkeep ]] || fail "missing required file: lib/jdbc/.gitkeep"

bash -n scripts/init_mysql.sh
bash -n scripts/bootstrap_jdbc.sh

tables=(
  eda_column_profile
  eda_default_rate_by_utilization
  eda_default_rate_by_age
  eda_default_rate_by_delinquency
  eda_missing_income_analysis
  model_comparison
  stream_predictions
  stream_predictions_stage
  stream_window_metrics
  stream_window_metrics_stage
)
for table in "${tables[@]}"; do
  grep -Eq "CREATE TABLE IF NOT EXISTS[[:space:]]+${table}[[:space:]]*\(" sql/schema.sql \
    || fail "missing DDL for $table"
  grep -Fq "$table" scripts/init_mysql.sh \
    || fail "init_mysql.sh must verify $table"
done

extract_table_ddl() {
  local table="$1"
  awk -v table="$table" '
    $0 ~ "^CREATE TABLE IF NOT EXISTS " table "[[:space:]]*\(" { found=1 }
    found { print }
    found && /^\);/ { exit }
  ' sql/schema.sql
}

window_ddl="$(extract_table_ddl stream_window_metrics)"
stage_ddl="$(extract_table_ddl stream_window_metrics_stage)"
grep -Fq "PRIMARY KEY (window_start, window_end, model_version)" <<< "$window_ddl" \
  || fail "stream_window_metrics must use the completed-window primary key"
if grep -Fq "PRIMARY KEY" <<< "$stage_ddl"; then
  fail "stream_window_metrics_stage must not define a primary key"
fi
for column in \
  window_start window_end model_version event_count default_count \
  avg_probability_default low_risk_count medium_risk_count high_risk_count; do
  grep -Eq "^[[:space:]]+${column}[[:space:]]" <<< "$window_ddl" \
    || fail "stream_window_metrics missing column: $column"
  grep -Eq "^[[:space:]]+${column}[[:space:]]" <<< "$stage_ddl" \
    || fail "stream_window_metrics_stage missing column: $column"
done
for column in window_start window_end; do
  grep -Eq "^[[:space:]]+${column}[[:space:]]+VARCHAR\(40\)" <<< "$window_ddl" \
    || fail "stream_window_metrics.$column must be VARCHAR(40)"
done
grep -Eq "^[[:space:]]+avg_probability_default[[:space:]]+DOUBLE" <<< "$window_ddl" \
  || fail "stream_window_metrics.avg_probability_default must be DOUBLE"
for column in event_count default_count low_risk_count medium_risk_count high_risk_count; do
  grep -Eq "^[[:space:]]+${column}[[:space:]]+BIGINT" <<< "$window_ddl" \
    || fail "stream_window_metrics.$column must be BIGINT"
done

grep -Fq "10 张表" scripts/init_mysql.sh \
  || fail "init_mysql.sh completion message must report 10 tables"

git check-ignore -q lib/jdbc/mysql-connector-j-8.4.0.jar \
  || fail "JDBC JAR must be ignored"
if git check-ignore -q lib/jdbc/.gitkeep; then
  fail "lib/jdbc/.gitkeep must not be ignored"
fi

grep -Eq '^URL=https://repo1\.maven\.org/maven2/com/mysql/mysql-connector-j/8\.4\.0/mysql-connector-j-8\.4\.0\.jar$' scripts/bootstrap_jdbc.sh \
  || fail "unexpected JDBC download URL"
grep -Eq '^SHA256=d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5$' scripts/bootstrap_jdbc.sh \
  || fail "unexpected JDBC SHA-256"

if grep -Eq 'set[[:space:]]+-x|echo[[:space:]]+"?\$MYSQL_PASSWORD|mysql[^\n]*-p' \
  scripts/init_mysql.sh scripts/bootstrap_jdbc.sh; then
  fail "script may expose the MySQL password"
fi

printf '[PASS] MySQL schema and bootstrap script contract\n'
