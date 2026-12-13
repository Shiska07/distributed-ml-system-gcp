#!/usr/bin/env bash
# 01_build_beam_template.sh
# Releases the Beam cleaning pipeline as a Dataflow Flex Template through CI, from the
# code on master (the same build a push runs; see etl/ingestion/cloudbuild.yaml):
#   image  → Artifact Registry: $AR_REPO/clean-trips:<commit>
#   spec   → $CODE/templates/clean-trips/<commit>.json (+ latest.json)
# Usage: bash etl/scripts/01_build_beam_template.sh

set -euo pipefail
source "$(git rev-parse --show-toplevel)/config/dev.env"
: "${REGION:?}"

gcloud builds triggers run clean-template --branch=master --region="$REGION"
echo ">> Started. Follow it in Cloud Build → History (region $REGION)."
