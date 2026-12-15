#!/usr/bin/env bash
# Package the importable source tree for spark-submit --py-files.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p dist
rm -f dist/credit_default_src.zip
(
  cd src
  zip -qr "$ROOT_DIR/dist/credit_default_src.zip" credit_default \
    -x 'credit_default/__pycache__/*' 'credit_default/*.pyc'
)
printf '源码包已生成: dist/credit_default_src.zip\n'
