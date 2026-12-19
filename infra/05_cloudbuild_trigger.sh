#!/usr/bin/env bash
# One-time setup: GitHub → Cloud Build triggers. On every push to master, each trigger
# tests and releases one part of the system if its files changed, in data-flow order:
#   clean-template   Beam cleaning Flex Template   (etl/ingestion, sql_queries)
#   features-release Spark features job + common/  (etl/features, common)
#   stream-predict   streaming Flex Template       (etl/streaming, and everything its parity
#                                                   test covers: ingestion, features, common)
#   train-image      training image                (training, common)
#   serve-image      serving image                 (serving, common)
# Run twice the first time: the first run creates the GitHub connection and prints a
# link to authorize it in the browser; the second run finishes the setup.
set -euo pipefail
source "$(git rev-parse --show-toplevel)/config/dev.env"

PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
CLOUDBUILD_AGENT="service-${PROJECT_NUMBER}@gcp-sa-cloudbuild.iam.gserviceaccount.com"

# --- APIs ---------------------------------------------------------------------
gcloud services enable cloudbuild.googleapis.com secretmanager.googleapis.com

# --- GitHub connection (stores the GitHub token in Secret Manager) -------------
gcloud projects add-iam-policy-binding "$PROJECT_ID" \
  --member="serviceAccount:$CLOUDBUILD_AGENT" --role="roles/secretmanager.admin" \
  --condition=None >/dev/null

if ! gcloud builds connections describe "$GITHUB_CONNECTION" --region="$REGION" >/dev/null 2>&1; then
  gcloud builds connections create github "$GITHUB_CONNECTION" --region="$REGION"
fi

STAGE=$(gcloud builds connections describe "$GITHUB_CONNECTION" --region="$REGION" \
  --format='value(installationState.stage)')
if [[ "$STAGE" != "COMPLETE" ]]; then
  echo "Authorize the GitHub connection in your browser:"
  gcloud builds connections describe "$GITHUB_CONNECTION" --region="$REGION" \
    --format='value(installationState.actionUri)'
  echo "Then run this script again."
  exit 0
fi

# --- Link the repository --------------------------------------------------------
if ! gcloud builds repositories describe "$GITHUB_REPO" \
     --connection="$GITHUB_CONNECTION" --region="$REGION" >/dev/null 2>&1; then
  gcloud builds repositories create "$GITHUB_REPO" \
    --remote-uri="https://github.com/${GITHUB_OWNER}/${GITHUB_REPO}.git" \
    --connection="$GITHUB_CONNECTION" --region="$REGION"
fi

# --- Build service account: push images, write logs ----------------------------
if ! gcloud iam service-accounts describe "$BUILD_SA" >/dev/null 2>&1; then
  gcloud iam service-accounts create cloud-build-train --display-name="Cloud Build: training image"
  sleep 60
fi
for ROLE in roles/artifactregistry.writer roles/logging.logWriter; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$BUILD_SA" --role="$ROLE" --condition=None >/dev/null
done

# Code bucket: read, create, and overwrite the "latest" pointers. This role can also delete,
# so commit folders stay unchanged through --no-clobber in the build, not through permissions.
gcloud storage buckets add-iam-policy-binding "$CODE" \
  --member="serviceAccount:$BUILD_SA" --role="roles/storage.objectUser" >/dev/null

# --- Triggers -------------------------------------------------------------------------------
# create_trigger NAME BUILD_CONFIG INCLUDED_FILES: skipped if NAME already exists
create_trigger() {
  if ! gcloud builds triggers describe "$1" --region="$REGION" >/dev/null 2>&1; then
    gcloud builds triggers create github \
      --name="$1" \
      --region="$REGION" \
      --repository="projects/${PROJECT_ID}/locations/${REGION}/connections/${GITHUB_CONNECTION}/repositories/${GITHUB_REPO}" \
      --branch-pattern='^master$' \
      --build-config="$2" \
      --included-files="$3" \
      --service-account="projects/${PROJECT_ID}/serviceAccounts/${BUILD_SA}"
  fi
}

# Data: cleaning (Beam) → features (Spark); the batch pipeline uses both through "latest" pointers
create_trigger clean-template   etl/ingestion/cloudbuild.yaml 'etl/ingestion/**,etl/sql_queries/**,etl/setup.py'
create_trigger features-release etl/features/cloudbuild.yaml  'etl/features/**,common/**'
create_trigger stream-predict   etl/streaming/cloudbuild.yaml 'etl/streaming/**,etl/ingestion/**,etl/features/**,etl/setup.py,etl/requirements.txt,common/**'

# Models: training → serving
create_trigger train-image      training/cloudbuild.yaml      'training/**,common/**'
create_trigger serve-image      serving/cloudbuild.yaml       'serving/**,common/**'

echo "Triggers:"
gcloud builds triggers list --region="$REGION" --format='table(name,filename,github.push.branch)'
