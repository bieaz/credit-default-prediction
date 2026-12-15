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
)
for table in "${tables[@]}"; do
  grep -Eq "CREATE TABLE IF NOT EXISTS[[:space:]]+${table}[[:space:]]*\(" sql/schema.sql \
    || fail "missing DDL for $table"
done
grep -Fq "model_comparison" scripts/init_mysql.sh \
  || fail "init_mysql.sh must verify model_comparison"
for table in stream_predictions stream_predictions_stage; do
  grep -Fq "$table" scripts/init_mysql.sh \
    || fail "init_mysql.sh must verify $table"
done
grep -Fq "8 张表" scripts/init_mysql.sh \
  || fail "init_mysql.sh completion message must report 8 tables"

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
