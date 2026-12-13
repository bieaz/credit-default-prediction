#!/usr/bin/env bash
# Create the project-local Python environment using Python 3.11.
# This script only manages Python packages; it does not create Spark,
# Kafka, MySQL, or business data resources.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PYTHON_VERSION="${PYTHON_VERSION:-3.11}"
INDEX_URL="${PIP_INDEX_URL:-https://pypi.tuna.tsinghua.edu.cn/simple}"
UV_BIN="${UV_BIN:-uv}"
REQUIREMENTS_FILE="${REQUIREMENTS_FILE:-$ROOT_DIR/requirements.lock.txt}"

if ! command -v "$UV_BIN" >/dev/null 2>&1; then
  printf '[FAIL] 未找到 uv。请先安装 uv，或设置 UV_BIN；当前依赖镜像为 %s\n' "$INDEX_URL" >&2
  exit 1
fi

printf '[INFO] 使用 uv: %s\n' "$(command -v "$UV_BIN")"
printf '[INFO] Python 版本: %s\n' "$PYTHON_VERSION"
printf '[INFO] Python 包镜像: %s\n' "$INDEX_URL"
printf '[INFO] 依赖锁定文件: %s\n' "$REQUIREMENTS_FILE"

if [[ ! -f "$REQUIREMENTS_FILE" ]]; then
  printf '[FAIL] 未找到依赖锁定文件: %s\n' "$REQUIREMENTS_FILE" >&2
  exit 1
fi

"$UV_BIN" python install "$PYTHON_VERSION" --no-progress
UV_DEFAULT_INDEX="$INDEX_URL" "$UV_BIN" venv --allow-existing --seed --python "$PYTHON_VERSION" "$ROOT_DIR/.venv"
"$UV_BIN" pip install \
  --python "$ROOT_DIR/.venv/bin/python" \
  --default-index "$INDEX_URL" \
  -r "$REQUIREMENTS_FILE"

printf '[INFO] 项目虚拟环境已就绪: %s\n' "$ROOT_DIR/.venv"
printf '[INFO] 激活命令: source %s/.venv/bin/activate\n' "$ROOT_DIR"
