#!/usr/bin/env bash
# One-time setup: the account the simulator (Cloud Run job) runs as, with only what it needs:
# publish to the trips topic, read the replay table and the raw archive, run queries.
# Run after simulation/infra/00_stream_pubsub.sh and simulation/stage/01_stage_stream_replay.sh.
set -euo pipefail
source "$(dirname "$0")/../../config/dev.env"
: "${PROJECT_ID:?}" "${REGION:?}" "${SIM_SA:?}" "${TRIPS_TOPIC:?}" "${STREAM_DATASET:?}"

if gcloud iam service-accounts describe "$SIM_SA" >/dev/null 2>&1; then
  echo "Service account exists, skipping: $SIM_SA"
else
  gcloud iam service-accounts create taxi-simulator --display-name="Streaming simulator"
  echo ">>> Created: $SIM_SA"
  echo "Waiting 30s for the new account to propagate..."
  sleep 30
fi

# Run queries (billed to the project)
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:$SIM_SA" --role="roles/bigquery.jobUser" --condition=None --quiet >/dev/null
echo "Granted roles/bigquery.jobUser"

# Publish to the trips topic only
gcloud pubsub topics add-iam-policy-binding "$TRIPS_TOPIC" \
  --member="serviceAccount:$SIM_SA" --role="roles/pubsub.publisher" >/dev/null
echo "Granted pubsub.publisher on $TRIPS_TOPIC"

# Read-only on two datasets: taxi_lake (replay table; dataset level, because restaging
# replaces the table) and the stream dataset (raw archive: where the last run stopped)
for DS_LOC in "taxi_lake:US" "$STREAM_DATASET:$REGION"; do
  bq query --use_legacy_sql=false --project_id="$PROJECT_ID" --location="${DS_LOC#*:}" \
    "GRANT \`roles/bigquery.dataViewer\` ON SCHEMA \`$PROJECT_ID.${DS_LOC%%:*}\`
     TO 'serviceAccount:$SIM_SA'" >/dev/null
  echo "Granted bigquery.dataViewer on ${DS_LOC%%:*}"
done
