"""
pipeline.py
Streaming prediction: live trips from Pub/Sub → the same cleaning and feature code as
batch → Vertex AI endpoint → BigQuery, seconds after each trip is published.

  Pub/Sub (trips-live-dataflow)
    → parse      landing_to_trip  (ingestion/sources.py, as batch "live")
    → clean      CleanTrip        (ingestion/transforms.py, as batch)
    → dedupe     drop a unique_key seen in the last 10 minutes (Pub/Sub delivers at least once)
    → batch      up to 50 events or 5 seconds, so the endpoint is not called once per trip
    → features   build_features   (common/, the function the Spark features job runs)
    → predict    the endpoint (serves the champion)
    → write      stream_predictions;  anything that fails → stream_rejects (stage + reason)

Only the plumbing (reading, batching, calling the endpoint, writing) lives here. The cleaning
and feature logic is imported, so batch and streaming cannot drift apart
(tests/test_stream_parity.py checks that both paths give identical features).

Run locally from the etl/ folder (streaming never ends: Ctrl+C to stop):
  python -m streaming.pipeline --project $PROJECT_ID --region $REGION \
      --subscription projects/$PROJECT_ID/subscriptions/trips-live-dataflow \
      --dataset $STREAM_DATASET --endpoint_name $ENDPOINT_NAME
"""

import argparse
import json
import logging
import time
from datetime import datetime, timezone

import apache_beam as beam
import pandas as pd
from apache_beam.options.pipeline_options import GoogleCloudOptions, PipelineOptions, StandardOptions
from apache_beam.transforms.deduplicate import DeduplicatePerKey
from apache_beam.utils.timestamp import Duration
from google.cloud import aiplatform

from ingestion.sources import landing_to_trip
from ingestion.transforms import REJECTED, CleanTrip
from taxi_features.features import FEATURE_COLUMNS, ID_COLUMNS, build_features

DEDUPE_SECONDS = 600                       # how long a unique_key is remembered
MAX_BATCH, MAX_BATCH_SECONDS = 50, 5       # endpoint call: whichever limit is reached first
PREDICT_ATTEMPTS = 3                       # brief endpoint errors are retried before rejecting


# ----------------------------- HELPERS ---------------------------------------

def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def to_iso(ts):
    """Pub/Sub publish time → ISO string. Its type differs between runners; None if missing."""
    for method in ("to_rfc3339", "isoformat", "ToJsonString"):
        if hasattr(ts, method):
            return getattr(ts, method)()
    return None


def reject(stage: str, reason: str, unique_key, payload) -> dict:
    """A stream_rejects row."""
    return {"stage": stage, "reason": reason, "unique_key": unique_key,
            "payload": json.dumps(payload, default=str), "rejected_at": utc_now()}


def features_for(trips: list[dict]) -> pd.DataFrame:
    """Clean trips → ID columns + features: the same call the Spark features job makes on
    each batch of silver rows (features/get_features.py: to_features)."""
    return build_features(pd.DataFrame(trips), keep=ID_COLUMNS)


# ----------------------------- DOFNS -----------------------------------------

class Parse(beam.DoFn):
    """Pub/Sub message → (trip, meta). meta keeps what the output needs but the trip doesn't."""
    def process(self, msg):
        body = msg.data.decode("utf-8", "replace")
        try:
            trip = landing_to_trip(json.loads(body))
        except Exception as e:                       # not JSON, wrong types, ...
            yield beam.pvalue.TaggedOutput(REJECTED, reject(
                "parse", repr(e), msg.attributes.get("unique_key"), body))
            return
        yield trip, {"event_time": msg.attributes.get("event_time"),
                     "publish_time": to_iso(msg.publish_time)}


class Clean(beam.DoFn):
    """Runs the batch CleanTrip unchanged and keeps each event's meta alongside
    (CleanTrip returns a new dict with only the silver fields)."""
    def setup(self):
        self.clean_trip = CleanTrip()

    def process(self, element):
        trip, meta = element
        for out in self.clean_trip.process(trip):    # non-card trips: no output, as in batch
            if isinstance(out, beam.pvalue.TaggedOutput):
                bad = out.value
                yield beam.pvalue.TaggedOutput(REJECTED, reject(
                    "clean", ",".join(bad["problems"]), bad["unique_key"], bad["raw"]))
            else:
                yield out, meta


class Predict(beam.DoFn):
    """A batch of (trip, meta) → features → endpoint → stream_predictions rows."""
    def __init__(self, project: str, region: str, endpoint_name: str, code_commit: str):
        self.project, self.region = project, region
        self.endpoint_name, self.code_commit = endpoint_name, code_commit

    def setup(self):
        # once per worker: find the endpoint by name (its ID changes when it is recreated)
        aiplatform.init(project=self.project, location=self.region)
        found = aiplatform.Endpoint.list(filter=f'display_name="{self.endpoint_name}"')
        if not found:
            raise RuntimeError(f"No endpoint named {self.endpoint_name}")
        self.endpoint = found[0]
        self.mlflow_versions = {}

    def mlflow_version(self, model: str, version_id: str) -> str:
        """Vertex model version → its MLflow version (label set by serving/deploy.py), cached."""
        if (model, version_id) not in self.mlflow_versions:
            labels = aiplatform.Model(f"{model}@{version_id}").labels
            self.mlflow_versions[(model, version_id)] = labels.get("mlflow_version", f"vertex-{version_id}")
        return self.mlflow_versions[(model, version_id)]

    def process(self, batch):
        features = features_for([trip for trip, _ in batch])
        instances = features[FEATURE_COLUMNS].to_dict("records")
        for attempt in range(1, PREDICT_ATTEMPTS + 1):
            try:
                response = self.endpoint.predict(instances=instances)
                break
            except Exception as e:
                if attempt == PREDICT_ATTEMPTS:      # give up on this batch: every trip → rejects
                    for trip, meta in batch:
                        yield beam.pvalue.TaggedOutput(REJECTED, reject(
                            "predict", repr(e), trip["unique_key"], {**trip, **meta}))
                    return
                time.sleep(2 ** attempt)

        version = self.mlflow_version(response.model_resource_name, response.model_version_id)
        now = utc_now()
        for (_, meta), row, pred in zip(batch, features.to_dict("records"), response.predictions):
            yield {
                "unique_key": row["unique_key"],
                "trip_start_ts": row["trip_start_ts"].isoformat(),
                "event_time": meta["event_time"],
                "probability": pred["probability"],
                "tip_over_20": pred["tip_over_20"],
                "model_version": version,
                "code_commit": self.code_commit,
                "publish_time": meta["publish_time"],
                "predicted_at": now,
            }


def write_to(table: str):
    """Append rows to an existing BigQuery table (infra/09_stream_tables.sql)."""
    return beam.io.WriteToBigQuery(
        table,
        method=beam.io.WriteToBigQuery.Method.STREAMING_INSERTS,
        create_disposition=beam.io.BigQueryDisposition.CREATE_NEVER,
        write_disposition=beam.io.BigQueryDisposition.WRITE_APPEND,
    )


# ----------------------------- PIPELINE --------------------------------------

def run(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--subscription", required=True,
                        help="projects/<project>/subscriptions/trips-live-dataflow")
    parser.add_argument("--dataset", required=True, help="BigQuery dataset, e.g. taxi_ml_stream")
    parser.add_argument("--endpoint_name", required=True, help="Vertex AI endpoint display name")
    parser.add_argument("--code_commit", default="local",
                        help="commit of this code, recorded with each prediction (set by the template)")

    # parse_known_args: our args go to `args`; everything else (--project, --region, --runner, ...) to Beam
    args, beam_args = parser.parse_known_args(argv)
    options = PipelineOptions(beam_args)
    options.view_as(StandardOptions).streaming = True
    gcp = options.view_as(GoogleCloudOptions)
    table = lambda name: f"{gcp.project}:{args.dataset}.{name}"

    with beam.Pipeline(options=options) as p:
        parsed = (p
            | "Read"  >> beam.io.ReadFromPubSub(subscription=args.subscription, with_attributes=True)
            | "Parse" >> beam.ParDo(Parse()).with_outputs(REJECTED, main="trips"))

        cleaned = parsed.trips | "Clean" >> beam.ParDo(Clean()).with_outputs(REJECTED, main="trips")

        scored = (cleaned.trips
            | "Key"     >> beam.Map(lambda e: (e[0]["unique_key"], e))
            | "Dedupe"  >> DeduplicatePerKey(processing_time_duration=Duration(seconds=DEDUPE_SECONDS))
            | "DropKey" >> beam.Values()
            | "Batch"   >> beam.BatchElements(min_batch_size=1, max_batch_size=MAX_BATCH,
                                              max_batch_duration_secs=MAX_BATCH_SECONDS)
            | "Predict" >> beam.ParDo(Predict(gcp.project, gcp.region, args.endpoint_name,
                                              args.code_commit)).with_outputs(REJECTED, main="rows"))

        scored.rows | "WritePredictions" >> write_to(table("stream_predictions"))

        ((parsed[REJECTED], cleaned[REJECTED], scored[REJECTED])
            | "AllRejects"   >> beam.Flatten()
            | "WriteRejects" >> write_to(table("stream_rejects")))


if __name__ == "__main__":
    logging.getLogger().setLevel(logging.INFO)
    run()
