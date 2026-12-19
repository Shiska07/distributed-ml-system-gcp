# Simulation

Turns held-out historical trips into "production" data, so the batch and streaming systems
can run on trips the model never saw. Everything here stands in for real producers (the taxi
meters); it is kept apart from the real system's setup in `infra/`.

| Feeds | Data | How it arrives |
|---|---|---|
| Batch ([pipelines/](../pipelines/README.md)) | April 2022 (`HOLDOUT_START`–`HOLDOUT_END`) | JSON files per day in `landing/live_trips/` and, separately, `landing/ground_truth/` |
| Streaming ([etl/streaming/](../etl/streaming/README.md)) | May 2022 (`STREAM_START`–`STREAM_END`) | one trip every 2 seconds, published to Pub/Sub `trips-live` |

Both send only what is known at payment (no `tips`, no `trip_total`): the ground truth is kept
apart, as in production.

## Files

| File | Kind | What it does |
|---|---|---|
| `infra/00_stream_pubsub.sh` | setup, once | topic `trips-live`; subscriptions `trips-live-archive` (→ BigQuery `raw_trips`) and `trips-live-dataflow` (for the streaming job) |
| `infra/01_simulator_service_account.sh` | setup, once | account `taxi-simulator`: publish to the topic, read the replay table and the archive |
| `stage/00_seed_landing_batched.sh` | data, once | one scan of the public table → April landing files (batch) |
| `stage/01_stage_stream_replay.sh` | data, once | one scan of the public table → `taxi_lake.stream_replay` (May, for the simulator) |
| `publish_trips.py` | the simulator | each run: resume after the last trip published (from `raw_trips`), publish up to `MAX_EVENTS` trips in trip-end order, exit |
| `Dockerfile`, `02_deploy_simulator.sh` | release | builds the image (tagged with the commit) and deploys the Cloud Run job `taxi-simulator` |

The public table is scanned once per window and staged: querying it on every simulator run
would scan gigabytes each time.

## Run

```bash
source config/dev.env

# One-time setup, in order
bash simulation/infra/00_stream_pubsub.sh
bash simulation/stage/01_stage_stream_replay.sh
bash simulation/infra/01_simulator_service_account.sh
bash simulation/02_deploy_simulator.sh             # needs simulation/ committed (image tag = commit)

# Publish trips: one run = MAX_EVENTS trips (default 1800 ≈ 1 hour at one every 2 s)
gcloud run jobs execute taxi-simulator --region "$REGION"
gcloud run jobs execute taxi-simulator --region "$REGION" --update-env-vars MAX_EVENTS=30 --wait

# Locally, as yourself
MAX_EVENTS=5 simulation/.venv/bin/python simulation/publish_trips.py
```

Cancelling a run is safe: the next one resumes from the archive. The job costs nothing
between runs.
