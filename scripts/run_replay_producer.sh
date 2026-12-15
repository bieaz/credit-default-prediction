#!/usr/bin/env bash
# Run the S4 controlled Kafka replay producer from a selected environment config.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

export CREDIT_DEFAULT_PROJECT_ROOT="$ROOT_DIR"
export PYTHONPATH="$ROOT_DIR/src${PYTHONPATH:+:$PYTHONPATH}"

exec "$ROOT_DIR/.venv/bin/python" "$ROOT_DIR/jobs/replay_producer.py" "$@"
