"""
publish_trips.py
Streaming simulator: replays staged trips (taxi_lake.stream_replay, see
stage/01_stage_stream_replay.sh) into the Pub/Sub topic as live production events, one every
INTERVAL_SECONDS, in trip-end order (a trip becomes an event at payment).

Each run continues after the last trip the simulator published (found in the raw archive,
taxi_ml_stream.raw_trips), sends up to MAX_EVENTS trips and exits, so it can run as a
Cloud Run job, started by hand or on a schedule.

Message body: the trip as JSON without tips/trip_total (what is known at payment), the same
fields as the landing files. Attributes: event_time (trip end, RFC 3339), unique_key, source.

Usage: source config/dev.env && MAX_EVENTS=5 python simulation/publish_trips.py
"""
import os
import time

from google.cloud import bigquery, pubsub_v1

PROJECT_ID = os.environ["PROJECT_ID"]
TOPIC = os.environ["TRIPS_TOPIC"]
ARCHIVE = f"{PROJECT_ID}.{os.environ['STREAM_DATASET']}.raw_trips"
REPLAY = f"{PROJECT_ID}.taxi_lake.stream_replay"
MAX_EVENTS = int(os.environ.get("MAX_EVENTS", "1800"))          # 1800 × 2 s ≈ one hour per run
INTERVAL = float(os.environ.get("INTERVAL_SECONDS", "2"))


def last_published(bq: bigquery.Client):
    """(trip_end, unique_key) of the last trip the simulator published, or None on the first run."""
    rows = list(bq.query(f"""
        SELECT TIMESTAMP(JSON_VALUE(attributes, '$.event_time')) AS t,
               JSON_VALUE(attributes, '$.unique_key') AS k
        FROM `{ARCHIVE}`
        WHERE JSON_VALUE(attributes, '$.source') = 'simulator'
        ORDER BY t DESC, k DESC
        LIMIT 1""").result())
    return (rows[0].t, rows[0].k) if rows else None


def next_trips(bq: bigquery.Client, after):
    """The next MAX_EVENTS trips after `after`, in replay order, each as a JSON string (body)."""
    P = bigquery.ScalarQueryParameter
    params = [P("n", "INT64", MAX_EVENTS)]
    where = ""
    if after:
        # Many trips share an end time (Chicago rounds to 15 minutes): unique_key breaks the tie
        where = "WHERE trip_end_timestamp > @t OR (trip_end_timestamp = @t AND unique_key > @k)"
        params += [P("t", "TIMESTAMP", after[0]), P("k", "STRING", after[1])]
    return bq.query(f"""
        SELECT unique_key, trip_end_timestamp, TO_JSON_STRING(trip) AS body
        FROM (SELECT * EXCEPT (tips, trip_total) FROM `{REPLAY}`) AS trip
        {where}
        ORDER BY trip_end_timestamp, unique_key
        LIMIT @n""", job_config=bigquery.QueryJobConfig(query_parameters=params)).result()


def main() -> None:
    bq = bigquery.Client(project=PROJECT_ID)
    publisher = pubsub_v1.PublisherClient()
    topic = publisher.topic_path(PROJECT_ID, TOPIC)

    after = last_published(bq)
    print(f"Resuming after {after[0]} {after[1]}" if after else "First run: starting from the beginning")

    n = 0
    for row in next_trips(bq, after):
        publisher.publish(
            topic, row.body.encode("utf-8"),
            event_time=row.trip_end_timestamp.strftime("%Y-%m-%dT%H:%M:%SZ"),
            unique_key=row.unique_key,
            source="simulator",
        ).result()                                   # wait until Pub/Sub has stored it
        n += 1
        print(f"{n:>5}  {row.trip_end_timestamp}  {row.unique_key}")
        time.sleep(INTERVAL)

    print(f"Published {n} trips" if n else "Nothing left to replay (extend STREAM_END and restage)")


if __name__ == "__main__":
    main()
