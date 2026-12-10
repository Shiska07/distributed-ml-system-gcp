-- Monitoring baseline for Vertex AI skew detection, built inside BigQuery.
--
-- Same join as training/load_dataset.py: train labels -> their feature rows, matched on
-- unique_key AND feature run. External tables read the gold parquet straight from GCS,
-- so nothing is downloaded. Output: taxi_monitoring.baseline_v1 (FEATURE_COLUMNS + label),
-- the table serving/monitoring.py looks for.
--
-- Run in the BigQuery console, or:
--   bq query --use_legacy_sql=false < serving/export_baseline.sql
--
-- For another dataset version, replace v1 everywhere.

-- 1. Dataset, in the endpoint's region
CREATE SCHEMA IF NOT EXISTS `chicago-taxi-tips-project.taxi_monitoring`
OPTIONS (location = 'us-central1');

-- 2. External tables over the gold parquet (no data copied; folders become columns)
--    labels:   gold/labels/v1/split=<split>/*.parquet           -> adds column `split`
--    features: gold/features/source=<S>/run_id=<R>/*.parquet    -> adds `source`, `run_id`
CREATE OR REPLACE EXTERNAL TABLE `chicago-taxi-tips-project.taxi_monitoring.ext_labels_v1`
WITH PARTITION COLUMNS
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://chicago-taxi-tips-project-lake/gold/labels/v1/*.parquet'],
  hive_partition_uri_prefix = 'gs://chicago-taxi-tips-project-lake/gold/labels/v1'
);

CREATE OR REPLACE EXTERNAL TABLE `chicago-taxi-tips-project.taxi_monitoring.ext_features`
WITH PARTITION COLUMNS
OPTIONS (
  format = 'PARQUET',
  uris = ['gs://chicago-taxi-tips-project-lake/gold/features/*.parquet'],
  hive_partition_uri_prefix = 'gs://chicago-taxi-tips-project-lake/gold/features'
);

-- 3. Baseline: train split joined to its features, a fixed 200k-row sample
--    (FARM_FINGERPRINT gives the same sample on every run)
CREATE OR REPLACE TABLE `chicago-taxi-tips-project.taxi_monitoring.baseline_v1`
OPTIONS (
  description = 'Monitoring baseline: train split of gold dataset v1, 200k-row sample. Built by serving/export_baseline.sql.',
  labels = [('dataset_version', 'v1')]
) AS
SELECT
  f.hour, f.day_of_week, f.is_weekend,
  f.trip_miles, f.trip_minutes, f.avg_speed_mph,
  f.fare, f.fare_per_mile, f.extras, f.tolls, f.has_extras,
  f.pickup_area, f.dropoff_area, f.is_airport, f.is_downtown, f.same_area,
  f.company,
  l.label
FROM `chicago-taxi-tips-project.taxi_monitoring.ext_labels_v1` AS l
JOIN `chicago-taxi-tips-project.taxi_monitoring.ext_features` AS f
  ON f.unique_key = l.unique_key
 AND CAST(f.run_id AS STRING) = CAST(l.feature_run_id AS STRING)
WHERE l.split = 'train'
ORDER BY FARM_FINGERPRINT(CAST(l.unique_key AS STRING))
LIMIT 200000;

-- 4. Check: every train label found its feature row (load_dataset.py fails if not)
SELECT
  COUNT(*) AS train_labels,
  COUNTIF(f.unique_key IS NULL) AS labels_without_features
FROM `chicago-taxi-tips-project.taxi_monitoring.ext_labels_v1` AS l
LEFT JOIN `chicago-taxi-tips-project.taxi_monitoring.ext_features` AS f
  ON f.unique_key = l.unique_key
 AND CAST(f.run_id AS STRING) = CAST(l.feature_run_id AS STRING)
WHERE l.split = 'train';
