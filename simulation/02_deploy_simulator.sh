#!/usr/bin/env bash
# 02_deploy_simulator.sh
# Builds the simulator image (tagged with the git commit) and creates or updates the
# Cloud Run job "taxi-simulator". Start runs with:
#   gcloud run jobs execute taxi-simulator --region "$REGION"
# Usage: bash simulation/02_deploy_simulator.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(dirname "$SCRIPT_DIR")"
source "$REPO_DIR/config/dev.env"

: "${PROJECT_ID:?}" "${REGION:?}" "${SIM_SA:?}" "${SIM_IMAGE:?}" "${TRIPS_TOPIC:?}" "${STREAM_DATASET:?}"

# The image tag is the commit, so the code must be committed
if [[ -n "$(git -C "$REPO_DIR" status --porcelain -- simulation/)" ]]; then
  echo "simulation/ has uncommitted changes: commit them first" >&2
  exit 1
fi
IMAGE="$SIM_IMAGE:$(git -C "$REPO_DIR" rev-parse --short HEAD)"

# Build in Cloud Build from simulation/ (Dockerfile there) and push to Artifact Registry
gcloud builds submit "$SCRIPT_DIR" --tag="$IMAGE" --project="$PROJECT_ID" --region="$REGION"

# Create or update the job. One run = up to MAX_EVENTS trips, then exit;
# no retries: the next run resumes from the archive anyway
gcloud run jobs deploy taxi-simulator \
  --image="$IMAGE" --region="$REGION" --project="$PROJECT_ID" \
  --service-account="$SIM_SA" \
  --set-env-vars="PROJECT_ID=$PROJECT_ID,TRIPS_TOPIC=$TRIPS_TOPIC,STREAM_DATASET=$STREAM_DATASET,MAX_EVENTS=1800,INTERVAL_SECONDS=2" \
  --cpu=1 --memory=512Mi --task-timeout=75m --max-retries=0

echo ">> Deployed taxi-simulator with $IMAGE"
