-- One-time setup: BigQuery tables for the hourly batch inference + evaluation pipeline.
--
-- BigQuery stores only what the pipeline produces (predictions, one metrics row per day).
-- Features and outcomes stay in GCS and are read through external tables.
--
-- Run before infra/07_batch_iam.sh (it grants access to this dataset):
--   bq query --use_legacy_sql=false --location=us-central1 < infra/06_batch_tables.sql
-- Safe to rerun: tables are created only if missing; external tables hold no data.

CREATE SCHEMA IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_batch`
OPTIONS (location = 'us-central1');

-- One row per trip: key + model output only. event_date = landing folder day D.
-- Partitioned by day, so a query or MERGE for one day reads only that day.
CREATE TABLE IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_batch.predictions` (
  unique_key    STRING NOT NULL,
  event_date    DATE   NOT NULL,
  probability   FLOAT64,
  tip_over_20   BOOL,
  model_version STRING
)
PARTITION BY event_date;

-- Inference pipeline: one row per predicted day, written last; a row for D means D is predicted.
-- Records the code and model versions used and the run_id of the day's trips and features.
CREATE TABLE IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_batch.inference_runs` (
  event_date       DATE NOT NULL,
  run_id           STRING NOT NULL,   -- silver trips + gold features run of this day
  model_version    STRING,            -- MLflow version of the champion used
  clean_template   STRING,            -- commit of the cleaning Flex Template used
  features_release STRING,            -- commit of the features job used (releases/<commit>/)
  n                INT64,             -- trips scored
  predicted_at     TIMESTAMP
);

-- Evaluation pipeline: one row per evaluated day (ground truth arrived); a row for D means D is done.
CREATE TABLE IF NOT EXISTS `chicago-taxi-tips-project.taxi_ml_batch.daily_performance` (
  event_date       DATE NOT NULL,
  model_version    STRING,
  run_id           STRING,            -- inference run that made the predictions (inference_runs)
  outcomes_run_id  STRING,            -- silver outcomes run with the ground truth
  n              INT64,
  positive_rate  FLOAT64,
  accuracy       FLOAT64,
  precision      FLOAT64,
  recall         FLOAT64,
  f1             FLOAT64,
  pr_auc         FLOAT64,
  evaluated_at   TIMESTAMP
);

-- Pointers to the parquet in GCS (no data copied). Folder names become columns:
--   gold/features/source=<S>/run_id=<R>/    -> source, run_id
--   silver/outcomes/source=<S>/run_id=<R>/  -> source, run_id
CREATE OR REPLACE EXTERNAL TABLE `chicago-taxi-tips-project.taxi_ml_batch.ext_features`
WITH PARTITION COLUMNS
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://chicago-taxi-tips-project-lake/gold/features/*.parquet'],
  hive_partition_uri_prefix = 'gs://chicago-taxi-tips-project-lake/gold/features'
);

CREATE OR REPLACE EXTERNAL TABLE `chicago-taxi-tips-project.taxi_ml_batch.ext_outcomes`
WITH PARTITION COLUMNS
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://chicago-taxi-tips-project-lake/silver/outcomes/*.parquet'],
  hive_partition_uri_prefix = 'gs://chicago-taxi-tips-project-lake/silver/outcomes'
);
