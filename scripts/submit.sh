#!/bin/bash
# usage: submit.sh [spark-submit options] -- <job> [job options]
set -euo pipefail

options=()
while [ "$1" != "--" ]; do options+=("$1"); shift; done
shift

# executors do not have the source mounted, so ship it with the job
archive="$(mktemp -d)/riskbytes.zip"
(cd /app/spark && python3 -m zipfile -c "$archive" riskbytes)

exec spark-submit --py-files "$archive" "${options[@]}" /app/spark/run.py "$@"
