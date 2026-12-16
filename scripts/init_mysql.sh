#!/usr/bin/env bash
# Create the database and ten fixed S2/S3/S5/S6 tables idempotently.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [[ ! -f "$ROOT_DIR/.env" ]]; then
  printf '缺少 %s/.env，无法读取 MySQL 连接配置\n' "$ROOT_DIR" >&2
  exit 1
fi

set -a
# shellcheck disable=SC1091
source "$ROOT_DIR/.env"
set +a

MYSQL_HOST="${MYSQL_HOST:-127.0.0.1}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DATABASE="${MYSQL_DATABASE:-credit_default}"

[[ "$MYSQL_DATABASE" =~ ^[A-Za-z0-9_]+$ ]] || {
  printf 'MYSQL_DATABASE 只能包含字母、数字和下划线\n' >&2
  exit 1
}
[[ -n "${MYSQL_USER:-}" ]] || {
  printf 'MYSQL_USER 不能为空\n' >&2
  exit 1
}
[[ -n "${MYSQL_PASSWORD:-}" ]] || {
  printf 'MYSQL_PASSWORD 不能为空\n' >&2
  exit 1
}

MYSQL_PWD="$MYSQL_PASSWORD" mysql \
  -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" \
  -e "CREATE DATABASE IF NOT EXISTS \`$MYSQL_DATABASE\` CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"

MYSQL_PWD="$MYSQL_PASSWORD" mysql \
  -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "$MYSQL_DATABASE" \
  < "$ROOT_DIR/sql/schema.sql"

existing_tables="$(
  MYSQL_PWD="$MYSQL_PASSWORD" mysql \
    -h "$MYSQL_HOST" -P "$MYSQL_PORT" -u "$MYSQL_USER" "$MYSQL_DATABASE" \
    -N -B -e "SHOW TABLES"
)"
for table in \
  eda_column_profile \
  eda_default_rate_by_utilization \
  eda_default_rate_by_age \
  eda_default_rate_by_delinquency \
  eda_missing_income_analysis \
  model_comparison \
  stream_predictions \
  stream_predictions_stage \
  stream_window_metrics \
  stream_window_metrics_stage; do
  grep -Fxq "$table" <<< "$existing_tables" || {
    printf '缺少 MySQL 表: %s\n' "$table" >&2
    exit 1
  }
done

printf 'MySQL 数据库 %s 和 10 张表已就绪\n' "$MYSQL_DATABASE"
