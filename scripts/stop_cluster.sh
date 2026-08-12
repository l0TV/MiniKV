#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

for id in n1 n2 n3; do
  pid_file="${ROOT_DIR}/data/${id}.pid"
  if [[ -f "${pid_file}" ]]; then
    pid="$(cat "${pid_file}")"
    if kill -0 "${pid}" 2>/dev/null; then
      kill "${pid}"
    fi
    rm -f "${pid_file}"
  fi
done

echo "MiniKV cluster stopped."
