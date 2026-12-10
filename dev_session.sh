#!/usr/bin/env bash
# Prepare a local terminal session for this project. Run with `source`, not `bash`:
#
#     source scripts/dev_session.sh
#
# Each check only acts when needed; logins open a browser only if a login is missing
# or expired. When done, this terminal has:
#   - gcloud logged in, on the project
#   - application default credentials (for Python: GCS, Vertex AI, MLflow client)
#   - config/dev.env loaded
#   - the training venv active
#   - MLFLOW_TRACKING_TOKEN set for the private MLflow server (valid ~1 hour)

ROOT="$(git rev-parse --show-toplevel)" || return 1
source "$ROOT/config/dev.env"

# 1. gcloud login (used by gcloud commands)
if [[ -z "$(gcloud auth list --filter=status:ACTIVE --format='value(account)')" ]]; then
  gcloud auth login --no-launch-browser || return 1
fi

# 2. Project
if [[ "$(gcloud config get-value project 2>/dev/null)" != "$PROJECT_ID" ]]; then
  gcloud config set project "$PROJECT_ID" || return 1
fi

# 3. Application default credentials (used by Python libraries)
if ! gcloud auth application-default print-access-token >/dev/null 2>&1; then
  gcloud auth application-default login --no-launch-browser || return 1
  gcloud auth application-default set-quota-project "$PROJECT_ID" || return 1
fi

# 4. Python environment
source "$ROOT/training/.venv/bin/activate" || return 1

# 5. MLflow server token (expires after ~1 hour: rerun this script to refresh)
export MLFLOW_TRACKING_TOKEN="$(gcloud auth print-identity-token)"

# 6. Summary + MLflow check
echo "account:  $(gcloud config get-value account 2>/dev/null)"
echo "project:  $(gcloud config get-value project 2>/dev/null)"
echo "python:   $(which python)"
if [[ "$(curl -s -m 30 -H "Authorization: Bearer $MLFLOW_TRACKING_TOKEN" "$MLFLOW_TRACKING_URI/health")" == "OK" ]]; then
  echo "mlflow:   OK"
else
  echo "mlflow:   not reachable (is Cloud SQL running? gcloud sql instances describe mlflow-db)"
fi
