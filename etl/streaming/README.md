# Streaming Prediction

An always-on Dataflow job that scores each live trip **seconds** after it is published, with
the **same cleaning and feature code as batch**. Live trips come from the simulator
([simulation/](../../simulation/README.md)); batch scoring of whole days is in
[pipelines/](../../pipelines/README.md).

```
simulator ──► Pub/Sub trips-live ──┬──► raw_trips        (archive: every message as sent, no code)
(Cloud Run job)                    └──► trips-live-dataflow ──► this job ──► stream_predictions
                                                                   │      └─► stream_rejects
                                                                   └──► Vertex AI endpoint (champion)
```

## Steps

| # | Step | Code |
|---|---|---|
| 1 | Read the subscription (message + attributes) | `ReadFromPubSub` |
| 2 | Parse the JSON body | **imported:** `landing_to_trip` (`ingestion/sources.py`, as batch "live") |
| 3 | Validate and type; non-card trips dropped | **imported:** `CleanTrip` (`ingestion/transforms.py`) |
| 4 | Drop a `unique_key` seen in the last 10 minutes (Pub/Sub delivers at least once) | `DeduplicatePerKey` |
| 5 | Group up to 50 events or 5 seconds, so the endpoint is not called per trip | `BatchElements` |
| 6 | Features | **imported:** `build_features` (`common/`), the call the Spark features job makes |
| 7 | Predict; brief errors retried 3 times | endpoint found by **name** (its ID changes when recreated) |
| 8 | Write predictions; anything that failed (parse, clean, predict) → rejects with stage and reason | `WriteToBigQuery` |

`streaming/pipeline.py` contains only the plumbing. The logic is imported, so batch and
streaming cannot drift apart, and `tests/test_stream_parity.py` checks it: the same raw trips
through the batch path (Beam → Parquet → Spark) and the streaming path must give the model
identical input.

## Tables (`taxi_ml_stream`, see `infra/09_stream_tables.sql`)

| Table | One row per | Notes |
|---|---|---|
| `raw_trips` | published message | written by Pub/Sub itself (BigQuery subscription) |
| `stream_predictions` | scored trip | `probability`, `tip_over_20`, `model_version` (MLflow), `code_commit`; `predicted_at − publish_time` = latency. Partitioned by prediction day |
| `stream_rejects` | failed event | `stage` (parse / clean / predict), `reason`, raw `payload` |

At-least-once delivery: a job restart can write a trip twice, so queries that need one row
per trip deduplicate on `unique_key`.

## Release (CI)

The trigger `stream-predict` runs `cloudbuild.yaml` on a push that changes this folder or
anything the parity test covers (`etl/ingestion`, `etl/features`, `common/`, `etl/setup.py`,
`etl/requirements.txt`):

1. **test:** all ETL tests, including parity (Java 17)
2. **build:** one image for the template launcher **and** the workers (Beam 2.76 SDK image +
   etl code + `common/`, pandas/numpy pinned as tested), built with `buildx` and pushed.
   The Dockerfile ends with an import check
3. **smoke-test:** the image's entrypoint must be the Beam worker program
4. **spec** `templates/stream-predict/<commit>.json`, then **latest.json**

Build notes: the Beam base image has zstd layers, which Cloud Build's Docker (20.10) cannot
pull, hence `buildx`; and `Dockerfile.dockerignore` replaces the root `.dockerignore`
(which leaves out `etl/` for the training image).

## Run

```bash
source config/dev.env
bash etl/scripts/05_run_stream_job.sh start    # latest release; updates the job in place if it is running
bash etl/scripts/05_run_stream_job.sh drain    # finish in-flight messages, then stop (billing stops)
```

While the job is stopped, new trips wait in `trips-live-dataflow` (up to 7 days) and are
scored on the next start. The job records its release commit with every prediction.

**Cost:** one `n1-standard-2` worker while running (about $3–5/day), plus the endpoint.
Drain the job when not in use.

**Run locally** (DirectRunner, reads the same subscription; Ctrl+C to stop), from `etl/`:

```bash
python -m streaming.pipeline --project $PROJECT_ID --region $REGION \
  --subscription projects/$PROJECT_ID/subscriptions/trips-live-dataflow \
  --dataset $STREAM_DATASET --endpoint_name $ENDPOINT_NAME
```

## Status

- Running end to end on Dataflow: median latency **about 4 s** from publish to BigQuery
  (mostly the 5-second batching window).
- Planned: Cloud Scheduler for the simulator; alerts on subscription backlog and Dataflow
  data freshness; evaluation of streaming predictions against ground truth.
