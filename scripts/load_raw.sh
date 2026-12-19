#!/bin/bash
# usage: load_raw.sh <local folder with the CSV files>
set -euo pipefail

source_dir="$1"
root="${RISKBYTES_ROOT:-hdfs://namenode:8020/riskbytes}"
tables="application_train bureau bureau_balance previous_application
        POS_CASH_balance installments_payments credit_card_balance"

for table in $tables; do
  file="$source_dir/$table.csv"
  [ -f "$file" ] || { echo "Missing $file" >&2; exit 1; }
  hdfs dfs -mkdir -p "$root/raw/$table"
  hdfs dfs -put -f "$file" "$root/raw/$table/"
done

hdfs dfs -du -h "$root/raw"
hdfs fsck "${root#hdfs://namenode:8020}/raw" -files -blocks | grep -E "block\(s\)|Total blocks|replication"
