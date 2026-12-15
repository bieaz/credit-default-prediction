#!/usr/bin/env bash
# Download the pinned MySQL Connector/J once and verify its content hash.
set -Eeuo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

URL=https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar
SHA256=d77962877d010777cff997015da90ee689f0f4bb76848340e1488f2b83332af5
DEST=lib/jdbc/mysql-connector-j-8.4.0.jar

mkdir -p "$(dirname "$DEST")"

verify_sha256() {
  local path="$1"
  local actual
  actual="$(sha256sum "$path" | awk '{print $1}')"
  [[ "$actual" == "$SHA256" ]]
}

if [[ -f "$DEST" ]]; then
  if verify_sha256 "$DEST"; then
    printf 'JDBC 驱动已存在且校验通过: %s\n' "$DEST"
    exit 0
  fi
  printf '现有 JDBC 驱动校验失败，将重新下载: %s\n' "$DEST" >&2
fi

TMP_FILE="$(mktemp "$DEST.tmp.XXXXXX")"
trap 'rm -f "$TMP_FILE"' EXIT

if command -v curl >/dev/null 2>&1; then
  curl --fail --location --silent --show-error "$URL" --output "$TMP_FILE"
else
  wget --quiet "$URL" --output-document="$TMP_FILE"
fi

if ! verify_sha256 "$TMP_FILE"; then
  printf 'JDBC 驱动 SHA-256 校验失败\n' >&2
  exit 1
fi

mv -f "$TMP_FILE" "$DEST"
trap - EXIT
printf 'JDBC 驱动已下载并校验: %s\n' "$DEST"
