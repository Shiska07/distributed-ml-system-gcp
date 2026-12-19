#!/usr/bin/env bash
# 01_stage_stream_replay.sh
# One scan of the public table → small staging table the streaming simulator replays from
# (querying the public table on every simulator run would scan gigabytes each time).
# Keeps all columns, including the tips (ground truth) for evaluating streaming predictions later.
# Usage: bash simulation/stage/01_stage_stream_replay.sh
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"      # simulation/stage/ → repo root
source "$REPO_DIR/config/dev.env"

: "${PROJECT_ID:?}" "${STREAM_START:?}" "${STREAM_END:?}"

STAGING="$PROJECT_ID.taxi_lake.stream_replay"     # taxi_lake is in the US, like the public table

bq query --use_legacy_sql=false --project_id="$PROJECT_ID" "
CREATE OR REPLACE TABLE \`$STAGING\`
CLUSTER BY trip_end_timestamp AS
SELECT *
FROM \`bigquery-public-data.chicago_taxi_trips.taxi_trips\`
WHERE trip_end_timestamp >= TIMESTAMP('$STREAM_START')
  AND trip_end_timestamp <  TIMESTAMP('$STREAM_END')"

echo ">> Done. $STAGING"
