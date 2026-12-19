#!/usr/bin/env bash
# One-time setup for streaming: the Pub/Sub topic live trips are published to, a raw
# archive of every message in BigQuery (a BigQuery subscription, no code), and the
# subscription the streaming Dataflow job reads from. Safe to rerun: skips what exists.
set -euo pipefail
source "$(dirname "$0")/../../config/dev.env"
: "${PROJECT_ID:?}" "${REGION:?}" "${SA:?}" "${STREAM_DATASET:?}" "${TRIPS_TOPIC:?}"

PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
PUBSUB_AGENT="service-${PROJECT_NUMBER}@gcp-sa-pubsub.iam.gserviceaccount.com"
ARCHIVE="$PROJECT_ID.$STREAM_DATASET.raw_trips"

gcloud services enable pubsub.googleapis.com --project="$PROJECT_ID"

# Dataset + raw archive table. These are the columns a BigQuery subscription writes with
# --write-metadata: the message body as sent (data) plus Pub/Sub's own fields
bq query --use_legacy_sql=false --project_id="$PROJECT_ID" --location="$REGION" "
  CREATE SCHEMA IF NOT EXISTS \`$PROJECT_ID.$STREAM_DATASET\` OPTIONS (location = '$REGION');
  CREATE TABLE IF NOT EXISTS \`$ARCHIVE\` (
    subscription_name STRING, message_id STRING, publish_time TIMESTAMP,
    data JSON, attributes JSON)
  PARTITION BY DATE(publish_time)" >/dev/null
echo "Table $ARCHIVE ready"

# Topic; keeps messages 7 days even after they are acked, so a subscription can be
# rewound (seek) to reprocess
gcloud pubsub topics describe "$TRIPS_TOPIC" --project="$PROJECT_ID" >/dev/null 2>&1 ||
  gcloud pubsub topics create "$TRIPS_TOPIC" --project="$PROJECT_ID" --message-retention-duration=7d
echo "Topic $TRIPS_TOPIC ready"

# Archive: Pub/Sub writes each message into raw_trips; its service agent may write that table only
bq query --use_legacy_sql=false --project_id="$PROJECT_ID" --location="$REGION" \
  "GRANT \`roles/bigquery.dataEditor\` ON TABLE \`$ARCHIVE\` TO 'serviceAccount:$PUBSUB_AGENT'" >/dev/null
gcloud pubsub subscriptions describe trips-live-archive --project="$PROJECT_ID" >/dev/null 2>&1 ||
  gcloud pubsub subscriptions create trips-live-archive --project="$PROJECT_ID" \
    --topic="$TRIPS_TOPIC" --bigquery-table="$PROJECT_ID:$STREAM_DATASET.raw_trips" --write-metadata
echo "Subscription trips-live-archive → raw_trips ready"

# Processing: the streaming Dataflow job (runs as taxi-etl) pulls from this subscription.
# Created here, not by the job, so messages wait (up to 7 days) while the job is stopped
gcloud pubsub subscriptions describe trips-live-dataflow --project="$PROJECT_ID" >/dev/null 2>&1 ||
  gcloud pubsub subscriptions create trips-live-dataflow --project="$PROJECT_ID" \
    --topic="$TRIPS_TOPIC" --ack-deadline=60 --message-retention-duration=7d
gcloud pubsub subscriptions add-iam-policy-binding trips-live-dataflow --project="$PROJECT_ID" \
  --member="serviceAccount:$SA" --role="roles/pubsub.subscriber" >/dev/null
echo "Subscription trips-live-dataflow ready (subscriber: $SA)"
