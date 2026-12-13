#!/usr/bin/env bash
# Read-only S0 environment baseline. Never writes to Kafka, MySQL, or HDFS.
set -u

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

ENV_FILE="$ROOT_DIR/.env"
if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE"
  set +a
fi

SECTION() {
  printf '\n===== %s =====\n' "$1"
}

VERSION_CMD() {
  local label="$1"
  shift
  local command_name="$1"
  if command -v "$command_name" >/dev/null 2>&1; then
    printf '[OK] %s\n' "$label"
    "$@" 2>&1 | head -20 || true
  else
    printf '[MISSING] %s (%s)\n' "$label" "$command_name"
  fi
}

SECTION "Versions"
VERSION_CMD "Python (system)" python3 --version
VERSION_CMD "Java" java -version
VERSION_CMD "spark-submit" spark-submit --version
VERSION_CMD "Hadoop" hadoop version
VERSION_CMD "YARN" yarn version
VERSION_CMD "Kafka CLI" kafka-topics.sh --version
VERSION_CMD "MySQL client" mysql --version

SECTION "Project Python environment"
PYTHON_BIN="${PYTHON_BIN:-$ROOT_DIR/.venv/bin/python}"
if [[ -x "$PYTHON_BIN" ]]; then
  printf '[OK] Project Python: %s\n' "$PYTHON_BIN"
  "$PYTHON_BIN" --version 2>&1
  "$PYTHON_BIN" - <<'PY' 2>&1 || echo '[WARN] Project Python dependencies are incomplete'
import importlib
for name in ('pyspark', 'pandas', 'numpy', 'pyarrow'):
    module = importlib.import_module(name)
    print(f'{name}={getattr(module, "__version__", "unknown")}')
PY
else
  printf '[MISSING] Project Python: %s\n' "$PYTHON_BIN"
fi

SECTION "YARN nodes"
if command -v yarn >/dev/null 2>&1; then
  timeout 30s yarn node -list 2>&1 || echo '[WARN] yarn node -list failed or timed out'
else
  echo '[MISSING] yarn'
fi

SECTION "Kafka broker and topics"
KAFKA_BOOTSTRAP_SERVERS="${KAFKA_BOOTSTRAP_SERVERS:-127.0.0.1:9092}"
if command -v kafka-topics.sh >/dev/null 2>&1; then
  timeout 30s kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --list 2>&1 || \
    echo '[WARN] Kafka broker is not reachable'
else
  echo '[MISSING] kafka-topics.sh'
fi

SECTION "MySQL listener and authentication"
if command -v ss >/dev/null 2>&1; then
  ss -ltn '( sport = :3306 )' 2>&1 || true
else
  echo '[SKIP] ss unavailable'
fi
if command -v mysql >/dev/null 2>&1 && [[ -n "${MYSQL_PASSWORD:-}" ]]; then
  if MYSQL_PWD="$MYSQL_PASSWORD" mysql \
      --protocol=TCP \
      --host="${MYSQL_HOST:-127.0.0.1}" \
      --port="${MYSQL_PORT:-3306}" \
      --user="${MYSQL_USER:-root}" \
      --connect-timeout=5 \
      --batch --skip-column-names \
      --execute='SELECT VERSION(), CURRENT_USER(), 1' 2>&1; then
    printf '[OK] MySQL authentication\n'
  else
    printf '[WARN] MySQL authentication failed\n'
  fi
else
  printf '[SKIP] MySQL credentials are not configured in .env\n'
fi

SECTION "HDFS training input"
HDFS_TRAINING_PATH="${HDFS_TRAINING_PATH:-hdfs://localhost:9000/data/give-me-some-credit/raw/cs-training.csv}"
if command -v hdfs >/dev/null 2>&1; then
  timeout 30s hdfs dfs -ls "$HDFS_TRAINING_PATH" 2>&1 || \
    echo '[WARN] HDFS training input is not accessible'
else
  echo '[MISSING] hdfs'
fi
