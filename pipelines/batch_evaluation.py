"""Hourly batch evaluation pipeline (Vertex AI Pipelines / KFP).

Ground truth (the tips) arrives after the trips were predicted. Each run evaluates ONE
day D that is predicted (inference_runs) and has ground truth, but no daily_performance row:
    plan_eval → clean outcomes (Dataflow) → evaluate (metrics → daily_performance;
                                                       PERFORMANCE_ALERT log line if too low)
"""
import argparse
import os
from pathlib import Path
from typing import NamedTuple

from google.cloud import aiplatform
from google_cloud_pipeline_components.v1.dataflow import DataflowFlexTemplateJobOp
from google_cloud_pipeline_components.v1.wait_gcp_resources import WaitGcpResourcesOp
from kfp import compiler, dsl

# From config/dev.env (run `source config/dev.env` first). Read when compiling, so each
# compiled pipeline (and its schedule) keeps the values it was built with.
PROJECT_ID = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
LAKE, TEMP, CODE = os.environ["LAKE"], os.environ["TEMP"], os.environ["CODE"]
ETL_SA, ML_SA = os.environ["SA"], os.environ["ML_SA"]
DATASET = os.environ["BATCH_DATASET"]
TRAIN_IMAGE = f"{os.environ['TRAIN_IMAGE']}:{os.environ['BATCH_IMAGE_TAG']}"
MIN_PR_AUC = float(os.environ["ALERT_MIN_PR_AUC"])   # alert when a day scores below these
MIN_F1 = float(os.environ["ALERT_MIN_F1"])


# --- Components -------------------------------------------------------------------------
# KFP ships only each component function's source to Vertex, not this file, so a
# component's imports must be inside the function (top-level imports would not exist there).

@dsl.component(base_image=TRAIN_IMAGE)
def plan_eval(project: str, lake: str, dataset: str, code: str) -> NamedTuple(
        "Plan", [("day", str), ("next_day", str), ("run_ts", str), ("outcomes_run_id", str),
                 ("clean_job", str), ("clean_spec", str),
                 ("run_id", str), ("model_version", str)]):
    """Which day to evaluate: the first day with an inference_runs row and a ground truth
    landing folder but no daily_performance row. Empty outputs when there is none."""
    from collections import namedtuple
    from datetime import date, datetime, timedelta, timezone
    import json
    from google.cloud import bigquery, storage

    Plan = namedtuple("Plan", ["day", "next_day", "run_ts", "outcomes_run_id", "clean_job",
                               "clean_spec", "run_id", "model_version"])
    gcs = storage.Client(project=project)
    bq = bigquery.Client(project=project)

    blobs = gcs.list_blobs(lake.removeprefix("gs://"), prefix="landing/ground_truth/", delimiter="/")
    list(blobs)                                        # prefixes fill in while iterating
    labelled = {p.rstrip("/").split("event_date=")[1] for p in blobs.prefixes if "event_date=" in p}

    # Latest inference run per predicted day (a day is predicted once, but be safe)
    predicted = {str(r.event_date): r for r in bq.query(f"""
        SELECT event_date, run_id, model_version FROM `{project}.{dataset}.inference_runs`
        QUALIFY ROW_NUMBER() OVER (PARTITION BY event_date ORDER BY predicted_at DESC) = 1""").result()}
    done = {str(r.event_date) for r in bq.query(
        f"SELECT event_date FROM `{project}.{dataset}.daily_performance`").result()}
    todo = sorted((labelled & predicted.keys()) - done)
    if not todo:
        return Plan(*[""] * len(Plan._fields))

    day = todo[0]
    next_day = str(date.fromisoformat(day) + timedelta(days=1))
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")

    # Cleaning template: latest.json is a copy of <commit>.json; the commit is its image tag
    bucket = gcs.bucket(code.removeprefix("gs://"))
    spec = json.loads(bucket.blob("templates/clean-trips/latest.json").download_as_text())
    clean_spec = f"templates/clean-trips/{spec['image'].rsplit(':', 1)[1]}.json"
    if not bucket.blob(clean_spec).exists():
        raise FileNotFoundError(f"{code}/{clean_spec} is missing")

    return Plan(day, next_day, run_ts,
                f"{day}_{next_day}_{run_ts}",          # outcomes run_id, as the Flex Template names it
                f"clean-outcomes-{day}-{run_ts}",      # Dataflow job name
                f"{code}/{clean_spec}",
                predicted[day].run_id, predicted[day].model_version)


@dsl.component(base_image=TRAIN_IMAGE)
def evaluate(project: str, dataset: str, day: str, run_id: str, outcomes_run_id: str,
             model_version: str, min_pr_auc: float, min_f1: float,
             max_tip_ratio: float = 1.0) -> NamedTuple("Metrics", [("n", int), ("f1", float),
                                                                     ("pr_auc", float)]):
    """Joins day D's predictions with its ground truth, computes the metrics, writes the
    daily_performance row and logs PERFORMANCE_ALERT when a metric is below its minimum."""
    from collections import namedtuple
    import json
    import pandas as pd
    from google.cloud import bigquery
    from sklearn.metrics import (accuracy_score, average_precision_score, f1_score,
                                 precision_score, recall_score)
    from taxi_features.features import create_label

    bq = bigquery.Client(project=project)
    ds = f"{project}.{dataset}"

    # Predictions + tips (outcomes) + fare (the features of the same inference run)
    rows = bq.query(f"""
        SELECT p.unique_key, p.probability, p.tip_over_20, o.tips, f.fare
        FROM `{ds}.predictions` p
        JOIN `{ds}.ext_outcomes` o
          ON o.unique_key = p.unique_key AND o.source = 'live' AND o.run_id = '{outcomes_run_id}'
        JOIN `{ds}.ext_features` f
          ON f.unique_key = p.unique_key AND f.source = 'live' AND f.run_id = '{run_id}'
        WHERE p.event_date = DATE '{day}'""").result()
    # Built by hand: to_dataframe() needs the db-dtypes package, which the image lacks
    df = pd.DataFrame([dict(r) for r in rows], columns=[f.name for f in rows.schema])

    # Same rows and label as training: drop implausible tips, then the shared label rule
    df = df[(df["fare"] > 0) & (df["tips"] <= df["fare"] * max_tip_ratio)]
    if df.empty:
        raise ValueError(f"No predictions with ground truth for {day}")
    y, y_pred, p = create_label(df), df["tip_over_20"].astype(int), df["probability"]

    metrics = {
        "n": len(df),
        "positive_rate": float(y.mean()),
        "accuracy": accuracy_score(y, y_pred),
        "precision": precision_score(y, y_pred, zero_division=0),
        "recall": recall_score(y, y_pred, zero_division=0),
        "f1": f1_score(y, y_pred, zero_division=0),
        "pr_auc": average_precision_score(y, p) if y.nunique() == 2 else None,  # needs both classes
    }
    print(json.dumps({"event_date": day, "model_version": model_version, **metrics}))

    # One row per evaluated day; this row also marks D as done
    P = bigquery.ScalarQueryParameter
    bq.query(f"""
        INSERT `{ds}.daily_performance` (event_date, model_version, run_id, outcomes_run_id, n,
            positive_rate, accuracy, precision, recall, f1, pr_auc, evaluated_at)
        VALUES (@day, @model_version, @run_id, @outcomes_run_id, @n, @positive_rate,
                @accuracy, @precision, @recall, @f1, @pr_auc, CURRENT_TIMESTAMP())""",
        job_config=bigquery.QueryJobConfig(query_parameters=[
            P("day", "DATE", day), P("model_version", "STRING", model_version),
            P("run_id", "STRING", run_id), P("outcomes_run_id", "STRING", outcomes_run_id),
            P("n", "INT64", metrics["n"]),
            *[P(k, "FLOAT64", metrics[k]) for k in
              ("positive_rate", "accuracy", "precision", "recall", "f1", "pr_auc")],
        ])).result()

    # Alert: a log line that the "Model performance dropped" alert policy watches for
    low = [f"{k}={metrics[k]:.3f} < {limit}" for k, limit in (("pr_auc", min_pr_auc), ("f1", min_f1))
           if metrics[k] is not None and metrics[k] < limit]
    if low:
        print(f"PERFORMANCE_ALERT event_date={day} model_version={model_version} " + ", ".join(low))

    Metrics = namedtuple("Metrics", ["n", "f1", "pr_auc"])
    return Metrics(metrics["n"], metrics["f1"], metrics["pr_auc"] if metrics["pr_auc"] is not None else -1.0)


# --- Pipeline ----------------------------------------------------------------------------

@dsl.pipeline(name="taxi-batch-evaluation")
def batch_evaluation(project: str = PROJECT_ID, lake: str = LAKE, dataset: str = DATASET,
                     min_pr_auc: float = MIN_PR_AUC, min_f1: float = MIN_F1):
    # Caching off everywhere: plan_eval gets the same inputs every hour but must look again,
    # and steps that change data must never be skipped
    plan = plan_eval(project=project, lake=lake, dataset=dataset, code=CODE)
    plan.set_caching_options(False)

    with dsl.If(plan.outputs["day"] != "", name="day-found"):

        # Clean: ground truth of day D → silver outcomes (run_id = plan.outcomes_run_id)
        clean = DataflowFlexTemplateJobOp(
            location=REGION,
            container_spec_gcs_path=plan.outputs["clean_spec"],
            job_name=plan.outputs["clean_job"],
            parameters={"source": "live", "dataset": "outcomes",
                        "start_date": plan.outputs["day"], "end_date": plan.outputs["next_day"],
                        "out_lake": lake, "run_ts": plan.outputs["run_ts"]},
            service_account_email=ETL_SA,
            staging_location=f"{TEMP}/dataflow/staging",
            temp_location=f"{TEMP}/dataflow/temp",
            ip_configuration="WORKER_IP_PRIVATE",           # = --disable-public-ips
            max_workers=4,
        )
        clean.set_caching_options(False)
        clean_done = WaitGcpResourcesOp(gcp_resources=clean.outputs["gcp_resources"])
        clean_done.set_caching_options(False)

        # Evaluate: predictions ⋈ outcomes ⋈ fare → daily_performance (+ alert line)
        scores = evaluate(project=project, dataset=dataset, day=plan.outputs["day"],
                          run_id=plan.outputs["run_id"],
                          outcomes_run_id=plan.outputs["outcomes_run_id"],
                          model_version=plan.outputs["model_version"],
                          min_pr_auc=min_pr_auc, min_f1=min_f1).after(clean_done)
        scores.set_caching_options(False)


# --- Run ---------------------------------------------------------------------------------
# python pipelines/batch_evaluation.py             → compile and start one run now
# python pipelines/batch_evaluation.py --schedule  → compile and create (or replace) the hourly schedule;
#                                                after that Vertex starts a run every hour by itself

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run the batch-evaluation pipeline once, or schedule it hourly.")
    p.add_argument("--schedule", action="store_true",
                   help="create (or replace) the hourly schedule instead of starting one run")
    args = p.parse_args()

    template = str(Path(__file__).with_suffix(".yaml"))
    compiler.Compiler().compile(batch_evaluation, template)

    aiplatform.init(project=PROJECT_ID, location=REGION)
    job = aiplatform.PipelineJob(
        display_name="taxi-batch-evaluation",
        template_path=template,
        pipeline_root=f"{TEMP}/pipeline_root",       # where Vertex keeps each step's outputs
    )

    if args.schedule:
        # A schedule keeps the pipeline as compiled now, so replace it after code changes
        schedule_name = "taxi-batch-evaluation-hourly"
        for old in aiplatform.PipelineJobSchedule.list(filter=f'display_name="{schedule_name}"'):
            old.delete()
            print(f"Deleted the old schedule {old.resource_name}")
        schedule = job.create_schedule(
            display_name=schedule_name,
            cron="30 * * * *",                       # every hour at :30 (UTC)
            max_concurrent_run_count=1,             # never two runs at once: they could pick the same day
            service_account=ML_SA,
        )
        print(f"Created {schedule_name}: {schedule.resource_name}")
    else:
        job.submit(service_account=ML_SA)         # returns at once; prints the console link
