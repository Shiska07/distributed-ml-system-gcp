# Pipelines

Two hourly **Vertex AI Pipelines** (KFP) that score production data with the champion model
and evaluate it once the ground truth arrives. They orchestrate the existing jobs (Beam
cleaning, Spark features) and add Batch Prediction and evaluation around them.

| Pipeline | File | Runs when | Writes |
|---|---|---|---|
| Batch inference | `batch_inference.py` | a landing day has **trips** | `predictions`, `inference_runs` |
| Batch evaluation | `batch_evaluation.py` | a predicted day has **ground truth** | `daily_performance`, `PERFORMANCE_ALERT` |

They are separate because tips (the ground truth) arrive after the trips: a day is predicted
as soon as its trips land and evaluated whenever its labels show up.

---

## Batch inference

Each run predicts **one** day D: the earliest `landing/live_trips/event_date=D/` without an
`inference_runs` row. When there is none, the run ends after the first step.

```
plan_run ──► clean trips ──► features ──► predict
day + versions   Dataflow        Dataproc      Batch Prediction → MERGE predictions → inference_runs row
```

1. **plan_run:** picks D and resolves the versions for this run (see *Versions*).
2. **Clean:** the Flex Template with `source=live, dataset=trips` for `[D, D+1)` → `silver/trips/source=live/run_id=<R>`.
3. **Features:** `get_features.py` on Dataproc Serverless → `gold/features/source=live/run_id=<R>`.
   Retried up to 2 times; a retry reuses the cleaned data and replaces an incomplete
   feature folder (one without `_manifest.json`).
4. **predict:**
   - copies the run's features into a temporary BigQuery table (Batch Prediction cannot read external tables)
   - runs Vertex Batch Prediction with the champion version (no endpoint needed)
   - checks that every row was scored
   - MERGEs into `predictions`, so a rerun of a day updates rows instead of duplicating them
   - writes the `inference_runs` row, last: it marks D as predicted

## Batch evaluation

Each run evaluates **one** day D that has an `inference_runs` row and a
`landing/ground_truth/event_date=D/` folder, but no `daily_performance` row.

```
plan_eval ──► clean outcomes ──► evaluate
                Dataflow          predictions ⋈ outcomes ⋈ fare → metrics → daily_performance (+ alert)
```

1. **plan_eval:** picks D and finds the inference run (`run_id`, `model_version`) that predicted it.
2. **Clean:** the Flex Template with `dataset=outcomes` → `silver/outcomes/source=live/run_id=<R2>`.
3. **evaluate:**
   - joins the day's predictions with the tips (outcomes) and the fares (the features the inference run used)
   - labels with the shared rule from `common/` (`tips / fare > 0.20`, implausible tips dropped), as in training
   - computes accuracy, precision, recall, F1 and PR-AUC, and inserts the `daily_performance` row
   - prints `PERFORMANCE_ALERT …` when PR-AUC or F1 is below `ALERT_MIN_PR_AUC` / `ALERT_MIN_F1`

---

## Tables (`taxi_ml_batch`)

| Table | One row per | Written by | Purpose |
|---|---|---|---|
| `predictions` | trip | inference | model output: `probability`, `tip_over_20`, `model_version` (partitioned by `event_date`) |
| `inference_runs` | predicted day | inference | done marker + versions used + `run_id` of the day's trips and features |
| `daily_performance` | evaluated day | evaluation | metrics; also the evaluation's done marker |
| `ext_features`, `ext_outcomes` | – | – | external tables over the parquet in GCS (no data copied) |

## Versions

Nothing in the pipeline code names a code or model version. CI keeps "latest" pointers up to
date, and the first step of each run turns them into exact versions, which `inference_runs` records:

| Part | Pointer (written by CI or promotion) | Recorded as |
|---|---|---|
| Cleaning template | `templates/clean-trips/latest.json` (`clean-template` trigger) | `clean_template` (commit) |
| Features job | `releases/latest.txt` (`features-release` trigger) | `features_release` (commit) |
| Model | Vertex Model Registry alias `@champion` | `model_version` (MLflow version) |

A run uses one consistent set even if CI releases or a new champion is promoted while it runs.
The image the steps run on (`taxi-train:$BATCH_IMAGE_TAG`) is fixed when a pipeline is compiled.

## Failures

- One day per run, one run at a time (schedules allow no overlap).
- A failed day has no done-marker row, so the next run retries it; cleaning and features
  write to a new `run_id`, and the MERGE keeps predictions free of duplicates.
- "Batch pipeline run failed" emails when a run of either pipeline fails, so a broken step
  can't leave a pipeline stuck on one day unnoticed.

---

## Setup

Settings come from `config/dev.env` (`BATCH_DATASET`, `BATCH_IMAGE_TAG`, `ALERT_MIN_PR_AUC`,
`ALERT_MIN_F1` and the shared project, bucket and account values). Run once, from the repo root:

| File | What it does |
|---|---|
| `infra/06_batch_tables.sql` | Creates the `taxi_ml_batch` dataset and the tables above. |
| `infra/07_batch_iam.sh` | Gives the pipelines' account (`ml-platform`) what it is missing: launch Dataflow and Dataproc jobs that run as `taxi-etl`, run BigQuery queries, write to `taxi_ml_batch` only, read the code bucket, write pipeline files to the temp bucket. |
| `infra/08_batch_alerts.sh` | Email alerts: "Batch pipeline run failed" and "Model performance dropped". |

```bash
source config/dev.env
bq query --use_legacy_sql=false --location=us-central1 < infra/06_batch_tables.sql
bash infra/07_batch_iam.sh
ALERT_EMAIL=you@example.com bash infra/08_batch_alerts.sh
uv venv pipelines/.venv --python 3.12 && uv pip install --python pipelines/.venv -r pipelines/requirements.txt
```

## Run

```bash
source config/dev.env
pipelines/.venv/bin/python pipelines/batch_inference.py               # one run now
pipelines/.venv/bin/python pipelines/batch_inference.py --schedule    # hourly at :00 UTC
pipelines/.venv/bin/python pipelines/batch_evaluation.py --schedule   # hourly at :30 UTC
```

A schedule keeps the pipeline as it was compiled, so rerun `--schedule` after changing a
pipeline (it replaces the old schedule). Pause or resume schedules in
**Vertex AI → Pipelines → Schedules**. Watch runs there, or check the tables:

```bash
bq query --use_legacy_sql=false --location=us-central1 \
  'SELECT * FROM `chicago-taxi-tips-project.taxi_ml_batch.inference_runs` ORDER BY event_date'
```

## Status

- Both pipelines run on their hourly schedules: all 30 days of the April holdout are predicted
  (`inference_runs`) and evaluated (`daily_performance`). The schedules are paused between sessions.
- Batch Prediction needs `instance_type: object` (only the low-level `JobServiceClient` sets it):
  by default BigQuery rows reach the model as lists, not `{"column": value}`.
- Not yet set up: the email alerts (`infra/08_batch_alerts.sh` has not been run).
- Planned: a Cloud Build trigger on `pipelines/**` that redeploys both schedules on push.
