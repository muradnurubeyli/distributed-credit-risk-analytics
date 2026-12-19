#!/bin/bash
# Runs from the host, because the scaling experiment adds and removes workers.
set -euo pipefail
cd "$(dirname "$0")/.."

in_client() {
  docker compose exec -T ${RISKBYTES_ROOT:+-e RISKBYTES_ROOT} ${RISKBYTES_RESULTS:+-e RISKBYTES_RESULTS} client "$@"
}

# grep -c reads all of its input; grep -q would fail the pipeline under pipefail
cluster_has() {
  [ "$(in_client yarn node -list 2>/dev/null | grep -c RUNNING)" = "$1" ] &&
    [ "$(in_client hdfs dfsadmin -report 2>/dev/null | grep -c "Live datanodes ($1)")" = 1 ]
}

scale() {
  docker compose up -d --no-recreate --scale worker="$1"
  for _ in $(seq 60); do
    cluster_has "$1" && return
    sleep 5
  done
  echo "Cluster did not reach $1 workers" >&2
  return 1
}

scale 3
in_client /app/scripts/experiments.py e1 e2 e3 e4 e6 e7 e8 "$@"
# largest first, so no data has to move between runs
for workers in 3 2 1; do
  scale "$workers"
  in_client /app/scripts/experiments.py e5 --workers "$workers" "$@"
done
scale 3
