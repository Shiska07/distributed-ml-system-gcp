# Pipelines

Vertex AI Pipelines (KFP) that orchestrate the existing jobs. Components are compiled into the
pipeline YAML and run on the `taxi-train` image, so this folder has no Dockerfile.

## Batch inference + evaluation (`batch_inference.py`, in progress)

Runs hourly. Each run processes one unprocessed landing day D:

1. **Pick day:** first `landing/live_trips/event_date=D/` with no row in `taxi_ml_batch.daily_performance`
2. **Clean:** Dataflow Flex Template, `source=live, dataset=all`, `[D, D+1)`
3. **Features:** Dataproc Serverless, `etl/features/get_features.py` on that silver run
4. **Predict:** Vertex Batch Prediction → MERGE into `taxi_ml_batch.predictions`
5. **Evaluate:** predictions + outcomes → one row in `taxi_ml_batch.daily_performance`
6. **Alert:** `PERFORMANCE_ALERT` log entry if precision or recall is below threshold

### One-time setup

Run once, in this order, from the repo root after `source dev_session.sh`:

| File | What it does |
|---|---|
| `infra/06_batch_tables.sql` | Creates the `taxi_ml_batch` dataset: `predictions` (key + model output per trip, partitioned by day), `daily_performance` (one metrics row per day; also the record of processed days), and external tables `ext_features` / `ext_outcomes` that read the parquet in GCS without copying it. |
| `infra/07_batch_iam.sh` | Gives the pipeline's account (`ml-platform`) what it is missing: launch and wait for Dataflow and Dataproc jobs that run as `taxi-etl`, run BigQuery queries, write to `taxi_ml_batch` only, read the code bucket, and write pipeline files to the temp bucket. |

```bash
bq query --use_legacy_sql=false --location=us-central1 < infra/06_batch_tables.sql
bash infra/07_batch_iam.sh
```
