#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build/minikv"
NODES="n1@127.0.0.1:7001,n2@127.0.0.1:7002,n3@127.0.0.1:7003"

if [[ ! -x "${BIN}" ]]; then
  echo "Build MiniKV first: cmake -S . -B build && cmake --build build -j" >&2
  exit 1
fi

mkdir -p "${ROOT_DIR}/data" "${ROOT_DIR}/data/logs"

for id in n1 n2 n3; do
  "${BIN}" server --id "${id}" --nodes "${NODES}" --data "${ROOT_DIR}/data/${id}" \
    >"${ROOT_DIR}/data/logs/${id}.log" 2>&1 &
  echo $! >"${ROOT_DIR}/data/${id}.pid"
done

echo "MiniKV cluster started."
echo "Try: ${BIN} client --addr 127.0.0.1:7001 status"
echo "Stop: ${ROOT_DIR}/scripts/stop_cluster.sh"
