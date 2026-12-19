"""
Parity: batch and streaming must turn the same trip into the same model input.

  batch:      landing JSON → landing_to_trip → CleanTrip → silver Parquet → Spark: to_features
  streaming:  landing JSON → landing_to_trip → CleanTrip → features_for

Both paths call the same functions. This checks that what happens between them (the Parquet
round trip, Spark → pandas, dicts → pandas) changes no feature value or type.
Needs pyspark and Java, like test_get_features.py.  Run: pytest etl -q
"""
import json

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from features.get_features import FEATURES_SCHEMA, to_features
from ingestion.pipeline import TRIP_SCHEMA
from ingestion.sources import landing_to_trip
from ingestion.transforms import CleanTrip
from streaming.pipeline import features_for
from taxi_features.features import FEATURE_COLUMNS, ID_COLUMNS

COLUMNS = ID_COLUMNS + FEATURE_COLUMNS

# Trips as the simulator publishes them (BigQuery TO_JSON_STRING), covering the awkward cases
RAW = [
    # ordinary downtown trip
    '{"unique_key":"a","taxi_id":"t1","payment_type":"Credit Card","company":"Flash Cab",'
    '"trip_start_timestamp":"2022-05-02T08:15:00Z","trip_end_timestamp":"2022-05-02T08:30:00Z",'
    '"trip_seconds":900,"trip_miles":3.2,"fare":14.5,"tolls":0,"extras":1,'
    '"pickup_community_area":8,"dropoff_community_area":32}',
    # no dropoff area, no company, missing extras/tolls
    '{"unique_key":"b","taxi_id":"t2","payment_type":"Credit Card","company":null,'
    '"trip_start_timestamp":"2022-05-07T23:45:00Z","trip_end_timestamp":"2022-05-08T00:15:00Z",'
    '"trip_seconds":1800,"trip_miles":12.0,"fare":31.0,"tolls":null,"extras":null,'
    '"pickup_community_area":28,"dropoff_community_area":null}',
    # airport, same pickup and dropoff area, Sunday midnight
    '{"unique_key":"c","taxi_id":"t3","payment_type":"Credit Card","company":" Sun Taxi ",'
    '"trip_start_timestamp":"2022-05-08T00:00:00Z","trip_end_timestamp":"2022-05-08T00:30:00Z",'
    '"trip_seconds":1500,"trip_miles":17.4,"fare":44.75,"tolls":0,"extras":4,'
    '"pickup_community_area":76,"dropoff_community_area":76}',
]


def clean_trips() -> list[dict]:
    """Both paths start the same way: parse the landing JSON, then the batch cleaning DoFn."""
    clean = CleanTrip()
    out = [o for raw in RAW for o in clean.process(landing_to_trip(json.loads(raw)))]
    assert all(isinstance(o, dict) for o in out) and len(out) == len(RAW), "every sample must be valid"
    return out


def batch_features(spark, tmp_path, trips: list[dict]) -> pd.DataFrame:
    """As in batch: Beam writes silver Parquet (TRIP_SCHEMA), the Spark job reads it back,
    casts the timestamp (as features/get_features.py main does) and runs to_features."""
    pq.write_table(pa.Table.from_pylist(trips, schema=TRIP_SCHEMA), tmp_path / "part.parquet")
    silver = spark.read.parquet(str(tmp_path))
    silver = silver.withColumn("trip_start_ts", F.col("trip_start_ts").cast("timestamp"))
    return silver.mapInPandas(to_features, schema=FEATURES_SCHEMA).toPandas()


def ordered(df: pd.DataFrame) -> pd.DataFrame:
    return df[COLUMNS].sort_values("unique_key").reset_index(drop=True)


def test_batch_and_streaming_give_identical_features(spark, tmp_path):
    trips = clean_trips()
    streaming = ordered(features_for(trips))
    batch = ordered(batch_features(spark, tmp_path, trips))
    # Same model input, compared as the JSON the endpoint receives: catches a changed value,
    # an int area sent as 8.0 instead of 8 (a different category to the encoder), or a
    # missing/reordered column. In-memory width (pandas int32 vs Spark int64 for hour and
    # day_of_week) is not compared: JSON, and so the model, cannot see it.
    as_sent = lambda df: json.dumps(df[FEATURE_COLUMNS].to_dict("records"))
    assert as_sent(streaming) == as_sent(batch)
    pd.testing.assert_frame_equal(streaming[ID_COLUMNS], batch[ID_COLUMNS])
