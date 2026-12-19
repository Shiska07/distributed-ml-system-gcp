-- One-time setup: BigQuery tables written by the streaming prediction job (etl/streaming/).
-- The dataset itself (and the raw message archive, raw_trips) comes from
-- simulation/infra/00_stream_pubsub.sh.
--   bq query --use_legacy_sql=false --location=us-central1 < infra/09_stream_tables.sql
-- Safe to rerun: tables are created only if missing.

CREATE SCHEMA IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_stream`
OPTIONS (location = 'us-central1');

-- One row per scored trip (at-least-once: a job restart can repeat a trip; dedupe on unique_key).
-- Partitioned by prediction day: "the last hour of streaming" reads only today's partition.
CREATE TABLE IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_stream.stream_predictions` (
  unique_key    STRING NOT NULL,
  trip_start_ts TIMESTAMP,
  event_time    TIMESTAMP,          -- trip end (payment): when the event happened
  probability   FLOAT64,
  tip_over_20   BOOL,
  model_version STRING,             -- MLflow version of the model that served it (as in batch)
  code_commit   STRING,             -- commit of the streaming template that produced it
  publish_time  TIMESTAMP,          -- when the event reached Pub/Sub
  predicted_at  TIMESTAMP           -- when the prediction was made; minus publish_time = latency
)
PARTITION BY DATE(predicted_at)
CLUSTER BY unique_key;

-- Events the job could not score, with where and why, and the raw input to inspect or replay
CREATE TABLE IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_stream.stream_rejects` (
  stage       STRING,               -- parse | clean | predict
  reason      STRING,
  unique_key  STRING,               -- when known
  payload     STRING,               -- raw message or record, as JSON
  rejected_at TIMESTAMP
)
PARTITION BY DATE(rejected_at);
