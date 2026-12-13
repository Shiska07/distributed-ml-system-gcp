#!/usr/bin/env bash
# One-time setup: email alerts for the batch inference pipeline.
#   1. Pipeline run failed: any step of the inference or evaluation pipeline failed after its
#      retries. Without this a broken step leaves a pipeline stuck on one day, retrying it
#      every hour without telling anyone.
#   2. Model performance dropped: the evaluation pipeline logged PERFORMANCE_ALERT because a
#      day's metrics fell below ALERT_MIN_PR_AUC / ALERT_MIN_F1 (config/dev.env).
# Both are log-based alerts: Cloud Monitoring watches Cloud Logging for matching entries.
# Usage: ALERT_EMAIL=you@example.com bash infra/08_batch_alerts.sh
set -euo pipefail
source "$(dirname "$0")/../config/dev.env"
: "${PROJECT_ID:?}" "${ALERT_EMAIL:?Set ALERT_EMAIL to the address that receives alerts}"

PIPELINES=taxi-batch-                  # taxi-batch-inference / -evaluation: each run ID starts with its name

# --- Email channel (reused if it already exists) ------------------------------
CHANNEL=$(gcloud beta monitoring channels list --project="$PROJECT_ID" \
  --filter="type=\"email\" AND labels.email_address=\"$ALERT_EMAIL\"" --format='value(name)' | head -1)
if [[ -z "$CHANNEL" ]]; then
  CHANNEL=$(gcloud beta monitoring channels create --project="$PROJECT_ID" \
    --display-name="Batch pipeline: $ALERT_EMAIL" --type=email \
    --channel-labels=email_address="$ALERT_EMAIL" --format='value(name)')
fi
echo "Channel: $CHANNEL"

# --- create_policy NAME FILTER DOC: log-based alert, skipped if NAME already exists ---
create_policy() {
  if [[ -n $(gcloud alpha monitoring policies list --project="$PROJECT_ID" \
               --filter="displayName=\"$1\"" --format='value(name)') ]]; then
    echo "Exists: $1"; return
  fi
  local file; file=$(mktemp)
  cat > "$file" <<EOF
{
  "displayName": "$1",
  "combiner": "OR",
  "conditions": [{"displayName": "$1", "conditionMatchedLog": {"filter": $(printf '%s' "$2" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')}}],
  "alertStrategy": {"notificationRateLimit": {"period": "3600s"}, "autoClose": "86400s"},
  "notificationChannels": ["$CHANNEL"],
  "documentation": {"mimeType": "text/markdown", "content": "$3"}
}
EOF
  gcloud alpha monitoring policies create --project="$PROJECT_ID" --policy-from-file="$file" >/dev/null
  rm -f "$file"
  echo "Created: $1"
}

# 1. A run of either pipeline ended in FAILED (at most one email per hour)
create_policy "Batch pipeline run failed" \
  "resource.type=\"aiplatform.googleapis.com/PipelineJob\"
resource.labels.pipeline_job_id=~\"^$PIPELINES\"
jsonPayload.state=\"PIPELINE_STATE_FAILED\"" \
  "A batch pipeline run failed. Open Vertex AI → Pipelines, find the red step and its logs. Until it is fixed, every hourly run retries the same day."

# 2. The evaluate step printed PERFORMANCE_ALERT (Vertex stores step output as textPayload)
create_policy "Model performance dropped" \
  "resource.type=\"ml_job\"
textPayload:\"PERFORMANCE_ALERT\"" \
  "A day's metrics fell below the minimum. The log line names the day, model version and metric. Compare with taxi_ml_batch.daily_performance and consider retraining."
