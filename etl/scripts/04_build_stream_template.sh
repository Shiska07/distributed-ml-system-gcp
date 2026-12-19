#!/usr/bin/env bash
# 04_build_stream_template.sh
# Releases the streaming prediction pipeline as a Dataflow Flex Template through CI, from the
# code on master (the same build a push runs; see etl/streaming/cloudbuild.yaml):
#   image  → Artifact Registry: $AR_REPO/stream-predict:<commit>  (launcher + workers)
#   spec   → $CODE/templates/stream-predict/<commit>.json (+ latest.json)
# Usage: bash etl/scripts/04_build_stream_template.sh

set -euo pipefail
source "$(git rev-parse --show-toplevel)/config/dev.env"
: "${REGION:?}"

gcloud builds triggers run stream-predict --branch=master --region="$REGION"
echo ">> Started. Follow it in Cloud Build → History (region $REGION)."
