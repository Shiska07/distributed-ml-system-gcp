#!/usr/bin/env bash
# 05_run_stream_job.sh
# Starts, updates or stops the streaming prediction job (Dataflow, runs until stopped).
#   start  → launch the latest released template (templates/stream-predict/latest.json);
#            if the job is already running, update it in place to that release instead
#            (no messages lost: the subscription holds them during the switch)
#   drain  → stop taking new messages, finish the ones in progress, then stop (billing stops)
# Usage: bash etl/scripts/05_run_stream_job.sh start|drain

set -euo pipefail
source "$(git rev-parse --show-toplevel)/config/dev.env"
: "${PROJECT_ID:?}" "${REGION:?}" "${CODE:?}" "${TEMP:?}" "${SA:?}" "${STREAM_DATASET:?}" "${ENDPOINT_NAME:?}"

JOB=stream-predict
ACTION=${1:?Usage: 05_run_stream_job.sh start|drain}
RUNNING=$(gcloud dataflow jobs list --region="$REGION" --status=active \
            --filter="name=$JOB" --format='value(id)' | head -1)

case "$ACTION" in
  start)
    # The release to run: latest.json names the image, and the image tag is the commit
    SPEC="$CODE/templates/stream-predict/latest.json"
    IMAGE=$(gcloud storage cat "$SPEC" | python3 -c 'import json, sys; print(json.load(sys.stdin)["image"])')
    COMMIT=${IMAGE##*:}

    gcloud dataflow flex-template run "$JOB" \
      --template-file-gcs-location="$CODE/templates/stream-predict/$COMMIT.json" \
      --region="$REGION" \
      --service-account-email="$SA" \
      --staging-location="$TEMP/dataflow/staging" \
      --temp-location="$TEMP/dataflow/temp" \
      --disable-public-ips \
      --enable-streaming-engine \
      --worker-machine-type=n1-standard-2 --num-workers=1 --max-workers=2 \
      --parameters="subscription=projects/$PROJECT_ID/subscriptions/trips-live-dataflow" \
      --parameters="dataset=$STREAM_DATASET,endpoint_name=$ENDPOINT_NAME,code_commit=$COMMIT" \
      --parameters="sdk_container_image=$IMAGE" \
      ${RUNNING:+--update}
    echo ">> $([[ -n "$RUNNING" ]] && echo Updated || echo Started) $JOB at $COMMIT. Dataflow → Jobs → $JOB (region $REGION)."
    ;;
  drain)
    [[ -n "$RUNNING" ]] || { echo "No running $JOB job"; exit 0; }
    gcloud dataflow jobs drain "$RUNNING" --region="$REGION"
    echo ">> Draining $RUNNING: it finishes in-flight messages, then stops."
    ;;
  *) echo "Usage: 05_run_stream_job.sh start|drain" >&2; exit 1 ;;
esac
