#!/usr/bin/env bash
# One-time setup: roles the batch inference pipeline needs. The pipeline runs as ML_SA
# (ml-platform) and launches Dataflow and Dataproc jobs that run as SA (taxi-etl).
# ML_SA already has Vertex AI, Artifact Registry, logging and lake read (03_ml_service_account.sh).
# Run after infra/06_batch_tables.sql (the BigQuery grant needs the dataset).
set -euo pipefail
source "$(dirname "$0")/../config/dev.env"
: "${PROJECT_ID:?}" "${REGION:?}" "${ML_SA:?}" "${SA:?}" "${CODE:?}" "${TEMP:?}"

DATASET=taxi_ml_batch

# Project-level roles:
#   dataflow.developer       - launch the cleaning Flex Template and wait for the job
#   dataproc.editor          - submit the features batch to Dataproc Serverless and wait
#   bigquery.jobUser         - run queries (pick day, MERGE, evaluate)
#   bigquery.readSessionUser - Batch Prediction reads its BigQuery input through the Storage API
for ROLE in dataflow.developer dataproc.editor bigquery.jobUser bigquery.readSessionUser; do
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$ML_SA" --role="roles/$ROLE" --condition=None --quiet >/dev/null
  echo "Granted roles/$ROLE"
done

# Act as taxi-etl: Dataflow and Dataproc jobs run as that account
gcloud iam service-accounts add-iam-policy-binding "$SA" \
  --member="serviceAccount:$ML_SA" --role="roles/iam.serviceAccountUser" >/dev/null
echo "Allowed $ML_SA to run jobs as $SA"

# Act as itself: the pipeline starts a Batch Prediction job that runs as ML_SA
gcloud iam service-accounts add-iam-policy-binding "$ML_SA" \
  --member="serviceAccount:$ML_SA" --role="roles/iam.serviceAccountUser" >/dev/null
echo "Allowed $ML_SA to run jobs as itself"

# Buckets: read the template spec and Spark code; write pipeline artifacts and staging files
gcloud storage buckets add-iam-policy-binding "$CODE" \
  --member="serviceAccount:$ML_SA" --role="roles/storage.objectViewer" >/dev/null
echo "Granted storage.objectViewer on $CODE"
gcloud storage buckets add-iam-policy-binding "$TEMP" \
  --member="serviceAccount:$ML_SA" --role="roles/storage.objectAdmin" >/dev/null
echo "Granted storage.objectAdmin on $TEMP"

# Write tables in this dataset only (not project-wide)
bq query --use_legacy_sql=false --project_id="$PROJECT_ID" --location="$REGION" \
  "GRANT \`roles/bigquery.dataEditor\` ON SCHEMA \`$PROJECT_ID.$DATASET\`
   TO 'serviceAccount:$ML_SA'" >/dev/null
echo "Granted bigquery.dataEditor on $DATASET"

echo ">> $ML_SA ready for the batch pipeline"
