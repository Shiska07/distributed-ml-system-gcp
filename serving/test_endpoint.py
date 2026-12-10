"""Smoke test for the deployed Vertex AI endpoint, using dummy feature rows.

Checks:
    1. a valid request returns one prediction per trip, with probabilities in [0, 1]
    2. a request with missing features is rejected with HTTP 400

Usage (from the repo root, after `source dev_session.sh`):
    python serving/test_endpoint.py
"""
import json
import os
import sys

import google.auth
from google.auth.transport.requests import AuthorizedSession

PROJECT_ID = os.environ["PROJECT_ID"]
REGION = os.environ["REGION"]
ENDPOINT_ID = os.environ["ENDPOINT_ID"]
URL = (f"https://{REGION}-aiplatform.googleapis.com/v1/projects/{PROJECT_ID}"
       f"/locations/{REGION}/endpoints/{ENDPOINT_ID}:rawPredict")

# Two realistic trips: a short downtown ride, and an O'Hare airport ride into the city
TRIPS = [
    {"hour": 14, "day_of_week": 2, "is_weekend": 0,
     "trip_miles": 3.1, "trip_minutes": 12.0, "avg_speed_mph": 15.5,
     "fare": 12.25, "fare_per_mile": 3.95, "extras": 1.0, "tolls": 0.0, "has_extras": 1,
     "pickup_area": 8, "dropoff_area": 32, "is_airport": 0, "is_downtown": 1, "same_area": 0,
     "company": "Flash Cab"},
    {"hour": 6, "day_of_week": 5, "is_weekend": 0,
     "trip_miles": 17.4, "trip_minutes": 35.0, "avg_speed_mph": 29.8,
     "fare": 44.0, "fare_per_mile": 2.53, "extras": 5.0, "tolls": 0.0, "has_extras": 1,
     "pickup_area": 76, "dropoff_area": 8, "is_airport": 1, "is_downtown": 1, "same_area": 0,
     "company": "Sun Taxi"},
]


def post(session, body: dict):
    return session.post(URL, data=json.dumps(body), headers={"Content-Type": "application/json"})


def check(name: str, ok: bool, detail: str = "") -> bool:
    print(f"{'PASS' if ok else 'FAIL'}  {name}  {detail}")
    return ok


def main():
    credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    session = AuthorizedSession(credentials)        # adds a fresh access token to each request
    results = []

    # 1. Valid request
    resp = post(session, {"instances": TRIPS})
    if not check("valid request returns 200", resp.status_code == 200,
                 f"(status {resp.status_code})"):
        print(resp.text[:500])
        sys.exit(1)

    body = resp.json()
    preds = body.get("predictions", [])
    results.append(check("one prediction per trip", len(preds) == len(TRIPS),
                         f"({len(preds)} for {len(TRIPS)})"))
    results.append(check("probabilities in [0, 1]",
                         all(0.0 <= p["probability"] <= 1.0 for p in preds)))
    print(f"      model version: {body.get('model_version')}")
    for trip, p in zip(TRIPS, preds):
        print(f"      fare ${trip['fare']:>5.2f}  airport={trip['is_airport']}  "
              f"p={p['probability']:.3f}  tip>20%: {p['tip_over_20']}")

    # 2. Invalid request: features missing
    resp = post(session, {"instances": [{"hour": 14, "fare": 12.25}]})
    results.append(check("missing features rejected with 400", resp.status_code == 400,
                         f"(status {resp.status_code})"))

    sys.exit(0 if all(results) else 1)


if __name__ == "__main__":
    main()
    