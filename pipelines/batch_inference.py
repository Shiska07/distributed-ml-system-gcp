"""Hourly batch inference pipeline (Vertex AI Pipelines / KFP).

Each run predicts ONE landing day D whose trips have arrived and that is not yet predicted:
    plan_run (day + versions) → clean trips (Dataflow) → features (Dataproc)
             → predict (Batch Prediction → MERGE into predictions → inference_runs row)
Ground truth arrives later; batch_evaluation.py scores the predictions then.

Our components are plain Python functions: KFP copies each function's source into the
compiled YAML, and Vertex runs it on the taxi-train image (which has common/ and the
Google Cloud libraries). Imports therefore go inside each function.
"""
import argparse
import os
from pathlib import Path
from typing import NamedTuple

from google.cloud import aiplatform
from google_cloud_pipeline_components.v1.dataflow import DataflowFlexTemplateJobOp
from google_cloud_pipeline_components.v1.dataproc import DataprocPySparkBatchOp
from google_cloud_pipeline_components.v1.wait_gcp_resources import WaitGcpResourcesOp
from kfp import compiler, dsl

# From config/dev.env (run `source config/dev.env` first). Read when compiling, so each
# compiled pipeline (and its schedule) keeps the values it was built with.
PROJECT_ID = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
LAKE, TEMP, CODE = os.environ["LAKE"], os.environ["TEMP"], os.environ["CODE"]
ETL_SA, ML_SA = os.environ["SA"], os.environ["ML_SA"]
DATASET = os.environ["BATCH_DATASET"]
MODEL_NAME = os.environ["MLFLOW_MODEL_NAME"]
TRAIN_IMAGE = f"{os.environ['TRAIN_IMAGE']}:{os.environ['BATCH_IMAGE_TAG']}"


# --- Components -------------------------------------------------------------------------
# KFP ships only each component function's source to Vertex, not this file, so a
# component's imports must be inside the function (top-level imports would not exist there).

@dsl.component(base_image=TRAIN_IMAGE)
def plan_run(project: str, region: str, lake: str, dataset: str, code: str,
             model_name: str) -> NamedTuple(
        "Plan", [("day", str), ("next_day", str), ("run_ts", str), ("run_id", str),
                 ("trips_path", str), ("clean_job", str),
                 ("clean_template", str), ("clean_spec", str),
                 ("features_release", str), ("features_job", str), ("features_zip", str),
                 ("model", str), ("model_version", str)]):
    """Which day to predict and with which versions, in one step (one machine start-up).
    Day: the first landing day with trips but no row in inference_runs; empty outputs
    when every day is done. Versions: the "latest" pointers turned into exact versions,
    so the whole run uses one consistent set even if CI releases or a new champion
    appears meanwhile."""
    from collections import namedtuple
    from datetime import date, datetime, timedelta, timezone
    import json
    from google.cloud import aiplatform, bigquery, storage

    Plan = namedtuple("Plan", ["day", "next_day", "run_ts", "run_id", "trips_path", "clean_job",
                               "clean_template", "clean_spec", "features_release",
                               "features_job", "features_zip", "model", "model_version"])
    gcs = storage.Client(project=project)

    # --- Day ---
    def landing_days(folder: str) -> set[str]:
        """Days with a landing/<folder>/event_date=<day>/ folder."""
        blobs = gcs.list_blobs(lake.removeprefix("gs://"), prefix=f"landing/{folder}/", delimiter="/")
        list(blobs)                                    # prefixes fill in while iterating
        return {p.rstrip("/").split("event_date=")[1] for p in blobs.prefixes if "event_date=" in p}

    ready = landing_days("live_trips")
    done = {str(row.event_date) for row in bigquery.Client(project=project).query(
        f"SELECT event_date FROM `{project}.{dataset}.inference_runs`").result()}
    todo = sorted(ready - done)
    if not todo:
        return Plan(*[""] * len(Plan._fields))       # nothing to do: skip the version lookups

    day = todo[0]
    next_day = str(date.fromisoformat(day) + timedelta(days=1))
    run_ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    run_id = f"{day}_{next_day}_{run_ts}"             # same format as the Flex Template

    # --- Versions ---
    bucket = gcs.bucket(code.removeprefix("gs://"))

    # Cleaning: latest.json is a copy of <commit>.json; the commit is its image tag
    spec = json.loads(bucket.blob("templates/clean-trips/latest.json").download_as_text())
    clean_template = spec["image"].rsplit(":", 1)[1]
    clean_spec = f"templates/clean-trips/{clean_template}.json"

    # Features: latest.txt holds the commit of the current release folder
    features_release = bucket.blob("releases/latest.txt").download_as_text().strip()
    features_dir = f"releases/{features_release}"

    for path in (clean_spec, f"{features_dir}/get_features.py", f"{features_dir}/taxi_features.zip"):
        if not bucket.blob(path).exists():
            raise FileNotFoundError(f"{code}/{path} is missing")

    # Model: the version with the champion alias, pinned by its version ID for this run
    aiplatform.init(project=project, location=region)
    found = aiplatform.Model.list(filter=f'display_name="{model_name}"')
    if not found:
        raise LookupError(f"No model {model_name} in the Vertex Model Registry")
    champion = aiplatform.Model(f"{found[0].resource_name}@champion")

    return Plan(day, next_day, run_ts, run_id,
                f"{lake}/silver/trips/source=live/run_id={run_id}",   # what clean writes
                f"clean-live-{day}-{run_ts}",                         # Dataflow job name
                clean_template, f"{code}/{clean_spec}",
                features_release, f"{code}/{features_dir}/get_features.py",
                f"{code}/{features_dir}/taxi_features.zip",
                f"{champion.resource_name}@{champion.version_id}",
                champion.labels.get("mlflow_version", champion.version_id))


@dsl.component(base_image=TRAIN_IMAGE)
def predict(project: str, region: str, dataset: str, service_account: str,
            day: str, run_id: str, model: str, model_version: str,
            clean_template: str, features_release: str) -> int:
    """Scores one feature run with Vertex Batch Prediction, MERGEs the results into
    predictions and records the run in inference_runs. Returns the number of rows scored."""
    import time
    from google.cloud import bigquery
    from google.cloud.aiplatform_v1 import JobServiceClient, types
    from taxi_features.features import FEATURE_COLUMNS

    bq = bigquery.Client(project=project, location=region)
    ds = f"{project}.{dataset}"
    tag = run_id.replace("-", "_")                    # table names allow only _ and letters/digits
    input_table = f"{ds}.bp_input_{tag}"

    # 1. Input: this run's features (key + model inputs), copied to a temporary table
    #    because Batch Prediction cannot read external tables. Expires after a day.
    bq.query(f"""
        CREATE OR REPLACE TABLE `{input_table}`
        OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL 1 DAY)) AS
        SELECT unique_key, {", ".join(FEATURE_COLUMNS)}
        FROM `{ds}.ext_features`
        WHERE source = 'live' AND run_id = '{run_id}'""").result()
    n_input = bq.get_table(input_table).num_rows
    if n_input == 0:
        raise ValueError(f"No features for run_id={run_id}")

    # 2. Batch Prediction: Vertex starts machines with the serving image, sends the rows
    #    as {"instances": [{"hour": 10, ...}, ...]} (the server ignores unique_key) and writes
    #    a new predictions_<time> table with the input columns + a `prediction` column.
    #    Created with the low-level client: the SDK's batch_predict() cannot set instance_type,
    #    and for BigQuery input Vertex would otherwise send each row as a list of values.
    client = JobServiceClient(client_options={"api_endpoint": f"{region}-aiplatform.googleapis.com"})
    job = client.create_batch_prediction_job(
        parent=f"projects/{project}/locations/{region}",
        batch_prediction_job=types.BatchPredictionJob(
            display_name=f"taxi-batch-{run_id}",
            model=model,
            input_config={"instances_format": "bigquery",
                          "bigquery_source": {"input_uri": f"bq://{input_table}"}},
            instance_config={"instance_type": "object"},        # rows as {"column": value}
            output_config={"predictions_format": "bigquery",
                           "bigquery_destination": {"output_uri": f"bq://{ds}"}},
            dedicated_resources={"machine_spec": {"machine_type": "n1-standard-2"},
                                 "starting_replica_count": 1, "max_replica_count": 2},
            service_account=service_account,
            labels={"event_date": day},
        ))
    print(f"Batch Prediction job: {job.name}")
    final = {"JOB_STATE_SUCCEEDED", "JOB_STATE_FAILED", "JOB_STATE_CANCELLED", "JOB_STATE_EXPIRED"}
    while (job := client.get_batch_prediction_job(name=job.name)).state.name not in final:
        time.sleep(60)                                # check once a minute
    if job.state.name != "JOB_STATE_SUCCEEDED":
        raise RuntimeError(f"Batch Prediction {job.state.name}: {job.error.message}")

    output_ds = job.output_info.bigquery_output_dataset.removeprefix("bq://")
    output = f"{output_ds}.{job.output_info.bigquery_output_table}"   # e.g. predictions_2026_12_13T...
    n_output = bq.get_table(output).num_rows
    if n_output != n_input:                           # failed rows go to an errors_ table
        raise ValueError(f"Scored {n_output} of {n_input} rows; see {output_ds}.errors_*")

    # 3. MERGE into predictions: a rerun of the same day updates rows instead of duplicating
    bq.query(f"""
        MERGE `{ds}.predictions` T
        USING (
          SELECT unique_key, DATE '{day}' AS event_date,
                 CAST(JSON_VALUE(prediction, '$.probability') AS FLOAT64) AS probability,
                 CAST(JSON_VALUE(prediction, '$.tip_over_20') AS BOOL)    AS tip_over_20,
                 '{model_version}' AS model_version
          FROM `{output}`) S
        ON T.event_date = DATE '{day}' AND T.unique_key = S.unique_key
        WHEN MATCHED THEN UPDATE SET probability = S.probability,
             tip_over_20 = S.tip_over_20, model_version = S.model_version
        WHEN NOT MATCHED THEN INSERT ROW""").result()

    # 4. Record the run, after the MERGE: a row in inference_runs means D is predicted
    bq.query(f"""
        INSERT `{ds}.inference_runs`
          (event_date, run_id, model_version, clean_template, features_release, n, predicted_at)
        VALUES (DATE '{day}', '{run_id}', '{model_version}', '{clean_template}',
                '{features_release}', {n_output}, CURRENT_TIMESTAMP())""").result()

    # 5. Temporary tables are no longer needed
    for table in (input_table, output, output.replace(".predictions_", ".errors_")):
        bq.delete_table(table, not_found_ok=True)
    return n_output


# --- Pipeline ----------------------------------------------------------------------------

@dsl.pipeline(name="taxi-batch-inference")
def batch_inference(project: str = PROJECT_ID, lake: str = LAKE, dataset: str = DATASET):
    # Caching off everywhere: plan_run gets the same inputs every hour but must look again,
    # and steps that change data must never be skipped
    plan = plan_run(project=project, region=REGION, lake=lake, dataset=dataset, code=CODE,
                    model_name=MODEL_NAME)
    plan.set_caching_options(False)

    with dsl.If(plan.outputs["day"] != "", name="day-found"):

        # Clean: landing day D → silver trips (run_id = plan.run_id); outcomes come later
        clean = DataflowFlexTemplateJobOp(
            location=REGION,
            container_spec_gcs_path=plan.outputs["clean_spec"],
            job_name=plan.outputs["clean_job"],
            parameters={"source": "live", "dataset": "trips",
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

        # Features: silver trips run → gold/features/source=live/run_id=<same run_id>
        # (same job as etl/scripts/02_run_spark_feature_jobs.sh; this op waits for the batch)
        # No batch_id: Dataproc rejects a reused ID, so each retry gets a generated one;
        # the label finds the batches of a day: gcloud dataproc batches list --filter=labels.event_date=…
        features = DataprocPySparkBatchOp(
            project=project,
            location=REGION,
            labels={"event_date": plan.outputs["day"]},
            main_python_file_uri=plan.outputs["features_job"],
            python_file_uris=[plan.outputs["features_zip"]],
            args=["--trips_path", plan.outputs["trips_path"],
                  "--features_root", f"{LAKE}/gold/features",
                  "--git_commit", plan.outputs["features_release"]],
            service_account=ETL_SA,
            runtime_config_version="2.2",
        ).after(clean_done)
        features.set_caching_options(False)
        features.set_retry(num_retries=2, backoff_duration="60s")   # reuses this run's clean output

        # Predict: features of this run → Batch Prediction → MERGE into predictions → inference_runs
        scored = predict(project=project, region=REGION, dataset=dataset, service_account=ML_SA,
                         day=plan.outputs["day"], run_id=plan.outputs["run_id"],
                         model=plan.outputs["model"],
                         model_version=plan.outputs["model_version"],
                         clean_template=plan.outputs["clean_template"],
                         features_release=plan.outputs["features_release"]).after(features)
        scored.set_caching_options(False)


# --- Run ---------------------------------------------------------------------------------
# python pipelines/batch_inference.py             → compile and start one run now
# python pipelines/batch_inference.py --schedule  → compile and create (or replace) the hourly schedule;
#                                                after that Vertex starts a run every hour by itself

if __name__ == "__main__":
    p = argparse.ArgumentParser(description="Run the batch-inference pipeline once, or schedule it hourly.")
    p.add_argument("--schedule", action="store_true",
                   help="create (or replace) the hourly schedule instead of starting one run")
    args = p.parse_args()

    template = str(Path(__file__).with_suffix(".yaml"))
    compiler.Compiler().compile(batch_inference, template)

    aiplatform.init(project=PROJECT_ID, location=REGION)
    job = aiplatform.PipelineJob(
        display_name="taxi-batch-inference",
        template_path=template,
        pipeline_root=f"{TEMP}/pipeline_root",       # where Vertex keeps each step's outputs
    )

    if args.schedule:
        # A schedule keeps the pipeline as compiled now, so replace it after code changes
        schedule_name = "taxi-batch-inference-hourly"
        for old in aiplatform.PipelineJobSchedule.list(filter=f'display_name="{schedule_name}"'):
            old.delete()
            print(f"Deleted the old schedule {old.resource_name}")
        schedule = job.create_schedule(
            display_name=schedule_name,
            cron="0 * * * *",                       # every hour at :00 (UTC)
            max_concurrent_run_count=1,             # never two runs at once: they could pick the same day
            service_account=ML_SA,
        )
        print(f"Created {schedule_name}: {schedule.resource_name}")
    else:
        job.submit(service_account=ML_SA)         # returns at once; prints the console link
