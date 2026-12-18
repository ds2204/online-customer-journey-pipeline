#!/usr/bin/env bash
# Load the silver events into BigQuery (works on the free BigQuery sandbox) and compare
# bytes scanned with and without partition pruning using dry runs (dry runs are free).
# Prereqs: gcloud auth login; gcloud config set project YOUR_PROJECT
set -euo pipefail
PROJECT=$(gcloud config get-value project)
DATASET=online
python - <<'PY'
import duckdb
duckdb.connect("data/warehouse.duckdb", read_only=True).execute(
  "COPY (SELECT platform, event_name, event_ts, device_id, customer_id, session_id, sku, transaction_id, revenue, stitched "
  "FROM silver_events) TO 'data/silver_events.parquet' (FORMAT PARQUET)")
PY
bq --location=US mk -d --if_exists "$PROJECT:$DATASET" || true
bq load --replace --source_format=PARQUET \
  --time_partitioning_field=event_ts --time_partitioning_type=DAY \
  --clustering_fields=customer_id,event_name \
  "$DATASET.silver_events" data/silver_events.parquet

echo "Full scan (no partition filter):"
bq query --use_legacy_sql=false --dry_run \
  "SELECT SUM(revenue) FROM \`$PROJECT.$DATASET.silver_events\` WHERE event_name = 'purchase'"
echo "Partition-pruned (last 7 days):"
bq query --use_legacy_sql=false --dry_run \
  "SELECT SUM(revenue) FROM \`$PROJECT.$DATASET.silver_events\`
   WHERE event_name = 'purchase' AND DATE(event_ts) >= '2026-11-24'"
