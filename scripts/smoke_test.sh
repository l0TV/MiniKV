#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN="${ROOT_DIR}/build/minikv"

"${ROOT_DIR}/scripts/start_cluster.sh"
trap '"${ROOT_DIR}/scripts/stop_cluster.sh" >/dev/null 2>&1 || true' EXIT

find_leader_port() {
  local output
  for port in 7001 7002 7003; do
    output="$("${BIN}" client --addr "127.0.0.1:${port}" status 2>/dev/null || true)"
    if [[ "${output}" == *"role=leader"* ]]; then
      echo "${port}"
      return 0
    fi
  done
  return 1
}

sleep 2
leader_port="$(find_leader_port)"
echo "Leader elected on port ${leader_port}"

"${BIN}" client --addr "127.0.0.1:${leader_port}" put language "C++"
value="$("${BIN}" client --addr "127.0.0.1:${leader_port}" get language)"
[[ "${value}" == "C++" ]]
sleep 1
for port in 7001 7002 7003; do
  local_value="$("${BIN}" client --addr "127.0.0.1:${port}" get-local language)"
  [[ "${local_value}" == "C++" ]]
done
echo "ReadIndex GET and local GET passed"

case "${leader_port}" in
  7001) leader_id=n1 ;;
  7002) leader_id=n2 ;;
  7003) leader_id=n3 ;;
esac
kill "$(cat "${ROOT_DIR}/data/${leader_id}.pid")"
rm -f "${ROOT_DIR}/data/${leader_id}.pid"

sleep 2
new_leader_port="$(find_leader_port)"
echo "New leader elected on port ${new_leader_port}"
value="$("${BIN}" client --addr "127.0.0.1:${new_leader_port}" get language)"
[[ "${value}" == "C++" ]]
echo "Leader failover and committed-data read passed"
