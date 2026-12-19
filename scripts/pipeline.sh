#!/bin/bash
# Runs every stage on whatever is already loaded into HDFS.
set -euo pipefail

root="${RISKBYTES_ROOT:-hdfs://namenode:8020/riskbytes}"
jar=/opt/jobs/riskbytes-mapreduce.jar
submit=/app/scripts/submit.sh
column=NAME_INCOME_TYPE

step() { echo; echo "=== $* ==="; }

step "MapReduce"
hdfs dfs -rm -r -f "$root/output/default-rate-mapreduce" "$root/output/payments-mapreduce"
hadoop jar "$jar" az.riskbytes.mr.DefaultRateJob \
  "$root/raw/application_train" "$root/output/default-rate-mapreduce" "$column"
hadoop jar "$jar" az.riskbytes.mr.PaymentHistoryJob \
  "$root/raw/installments_payments" "$root/output/payments-mapreduce"

step "Parquet"
$submit -- ingest

step "RDD and DataFrame versions"
for job in default-rate payments; do
  for engine in rdd df; do
    $submit -- aggregate "$job" --engine "$engine" --column "$column"
  done
done

step "Cross-engine validation"
$submit -- validate

step "Features, analysis, models"
$submit -- features
$submit -- analysis
$submit -- train
