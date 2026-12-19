#!/usr/bin/env bash
# One-time setup: roles the streaming prediction job needs. The job runs on Dataflow as
# SA (taxi-etl), which already has dataflow.worker and project-wide bigquery.dataEditor
# (01_etl_service_account.sh) and pubsub.subscriber on its subscription
# (simulation/infra/00_stream_pubsub.sh).
set -euo pipefail
source "$(dirname "$0")/../config/dev.env"
: "${PROJECT_ID:?}" "${SA:?}"

# Call the Vertex AI endpoint (online predictions)
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:$SA" --role="roles/aiplatform.user" --condition=None --quiet >/dev/null
echo "Granted roles/aiplatform.user"

# Dataflow reads the subscription's settings when the job starts (subscriber only covers pulling)
gcloud pubsub subscriptions add-iam-policy-binding trips-live-dataflow --project="$PROJECT_ID" \
  --member="serviceAccount:$SA" --role="roles/pubsub.viewer" >/dev/null
echo "Granted pubsub.viewer on trips-live-dataflow"

echo ">> $SA ready for the streaming job"
