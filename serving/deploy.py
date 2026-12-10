"""Deploy the MLflow @champion model to a Vertex AI endpoint.

Steps:
    1. download the @champion model from MLflow, add serving.json (version + threshold)
    2. upload the folder to GCS
    3. register it in the Vertex Model Registry with the taxi-serve image
    4. create the endpoint (first time only)
    5. deploy with 100% of traffic, then remove the previously deployed version

Usage (from the repo root, after `source config/dev.env`):
    export MLFLOW_TRACKING_TOKEN=$(gcloud auth print-identity-token)
    python serving/deploy.py                          # deploy @champion with taxi-serve:latest
    python serving/deploy.py --image_tag 47731f8      # pin the serving image to a commit
    python serving/deploy.py --undeploy               # stop serving (machine stops, billing stops)
"""
import json
import os
import tempfile
from argparse import ArgumentParser
from pathlib import Path

import mlflow
from google.cloud import aiplatform, storage
from mlflow import MlflowClient

MODEL_NAME = os.environ.get("MLFLOW_MODEL_NAME", "taxi-tip-classifier")
ENDPOINT_NAME = "taxi-tips-endpoint"


# --- Steps 1-2: MLflow model -> GCS ------------------------------------------------

def export_champion(alias: str) -> tuple[str, str]:
    """Copy the aliased model + serving.json to GCS. Returns (MLflow version, GCS folder)."""
    client = MlflowClient()
    mv = client.get_model_version_by_alias(MODEL_NAME, alias)
    threshold = float(mv.tags["threshold"])

    local_dir = Path(tempfile.mkdtemp())
    mlflow.artifacts.download_artifacts(artifact_uri=f"models:/{MODEL_NAME}/{mv.version}",
                                        dst_path=str(local_dir / "model"))
    (local_dir / "serving.json").write_text(json.dumps(
        {"model_version": mv.version, "threshold": threshold, "mlflow_run_id": mv.run_id}))

    bucket_name = os.environ["MLFLOW_BUCKET"].removeprefix("gs://")
    prefix = f"serving-models/{MODEL_NAME}/v{mv.version}"
    bucket = storage.Client().bucket(bucket_name)
    for path in local_dir.rglob("*"):
        if path.is_file():
            bucket.blob(f"{prefix}/{path.relative_to(local_dir)}").upload_from_filename(str(path))

    print(f"Exported {MODEL_NAME} v{mv.version} (@{alias}, threshold {threshold:.3f})")
    return mv.version, f"gs://{bucket_name}/{prefix}"


# --- Step 3: Vertex Model Registry -------------------------------------------------

def register_in_vertex(version: str, artifact_uri: str, image: str,
                       alias: str) -> aiplatform.Model:
    """Upload as a new version of one Vertex model (created on first use), with the MLflow alias."""
    alias = alias.replace("_", "-")       # Vertex aliases allow letters, digits and hyphens only
    existing = aiplatform.Model.list(filter=f'display_name="{MODEL_NAME}"')

    # An alias names one version: take it off the old version before the new one gets it
    if existing:
        registry = aiplatform.models.ModelRegistry(existing[0].resource_name)
        for v in registry.list_versions():
            if alias in (v.version_aliases or []):
                registry.remove_version_aliases([alias], v.version_id)

    model = aiplatform.Model.upload(
        display_name=MODEL_NAME,
        parent_model=existing[0].resource_name if existing else None,   # add a version
        artifact_uri=artifact_uri,
        serving_container_image_uri=image,
        serving_container_predict_route="/predict",
        serving_container_health_route="/health",
        serving_container_ports=[8080],
        labels={"mlflow_version": str(version)},
        version_aliases=[alias],
    )
    print(f"Registered in Vertex: {model.resource_name} (version {model.version_id})")
    return model


# --- Steps 4-5: endpoint -------------------------------------------------------------

def get_or_create_endpoint() -> aiplatform.Endpoint:
    """Find the endpoint, or create it with request-response logging for model monitoring.

    Vertex writes every request and response to taxi_monitoring.request_response_logging
    (table created on first use), which Model Monitoring reads as live data.
    """
    found = aiplatform.Endpoint.list(filter=f'display_name="{ENDPOINT_NAME}"')
    if found:
        return found[0]
    endpoint = aiplatform.Endpoint.create(
        display_name=ENDPOINT_NAME,
        enable_request_response_logging=True,
        request_response_logging_sampling_rate=1.0,
        request_response_logging_bq_destination_table=f"bq://{os.environ['PROJECT_ID']}.taxi_monitoring",
    )
    print(f"Created endpoint {endpoint.resource_name}: set ENDPOINT_ID={endpoint.name} in config/dev.env")
    return endpoint


def undeploy_all(endpoint: aiplatform.Endpoint, keep_id: str | None = None):
    """Remove every deployed model except keep_id."""
    for dm in endpoint.list_models():
        if dm.id != keep_id:
            endpoint.undeploy(deployed_model_id=dm.id)
            print(f"Undeployed {dm.display_name}")


def main():
    parser = ArgumentParser(description="Deploy the MLflow champion to a Vertex AI endpoint.")
    parser.add_argument("--alias", default="champion", help="MLflow alias to deploy.")
    parser.add_argument("--image_tag", default="latest", help="taxi-serve image tag.")
    parser.add_argument("--machine", default="n1-standard-2", help="Endpoint machine type.")
    parser.add_argument("--undeploy", action="store_true",
                        help="Remove all models from the endpoint and stop.")
    args = parser.parse_args()

    aiplatform.init(project=os.environ["PROJECT_ID"], location=os.environ["REGION"])
    endpoint = get_or_create_endpoint()

    if args.undeploy:
        undeploy_all(endpoint)
        print("Endpoint has no deployed models (no machine running).")
        return

    version, artifact_uri = export_champion(args.alias)
    image = f"{os.environ['AR_REPO']}/taxi-serve:{args.image_tag}"
    model = register_in_vertex(version, artifact_uri, image, args.alias)

    print(f"Deploying to {ENDPOINT_NAME} on {args.machine} (takes ~10-20 min)...")
    model.deploy(
        endpoint=endpoint,
        deployed_model_display_name=f"{MODEL_NAME}-v{version}",
        machine_type=args.machine,
        min_replica_count=1,
        max_replica_count=1,
        traffic_percentage=100,
    )
    
    endpoint = aiplatform.Endpoint(endpoint.resource_name)      # reload: fresh list of models
    new_ids = [dm.id for dm in endpoint.list_models()
               if dm.display_name == f"{MODEL_NAME}-v{version}"]
    if not new_ids:
        raise SystemExit("New model not found on the endpoint after deploy; nothing undeployed.")
    undeploy_all(endpoint, keep_id=new_ids[-1])
    
    print(f"Serving v{version} at endpoint {endpoint.resource_name}")
    print("Monitoring still points at the old deployment: rerun python serving/monitoring.py")


if __name__ == "__main__":
    main()
    