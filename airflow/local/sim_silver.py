"""Offline simulator input for ML validation. No publication to a Kafka broker."""
import os
import sys
from targets import check_storage
from spark.processing import process_stops, read_gtfs
from spark.storage import session, storage_root, upsert_hudi, SILVER_DELAYS
from ml.train import latest_simulated_rows
from ml.common import split_service_dates
from pyspark.sql import functions as F

check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
root = storage_root(None)
s = session("IL14 simulator acceptance", root)
s.sparkContext.setLogLevel("ERROR")
try:
    path, dataset = sys.argv[1:]
    if not dataset.startswith("sim:") or not path.startswith("file:///tmp/"):
        raise ValueError("Expected local simulator files")
    raw = s.read.schema("offset LONG,key STRING,value STRING").json(path + "/events.jsonl")
    records = raw.selectExpr("cast(key as binary) key", "cast(value as binary) value",
                             "'fixture_stop_events_v1' kafka_topic", "0 kafka_partition",
                             "offset kafka_offset", "timestamp '2026-12-12 12:00:00' kafka_timestamp")
    silver, _ = process_stops(records, read_gtfs(s, path))
    silver = silver.persist()
    count = raw.count()
    accepted = silver.where((F.col("dataset_id") == dataset) & (F.col("kind") == "simulated"))
    assert accepted.count() == count == accepted.select("event_id").distinct().count() > 0
    print("ACCEPTED", count, flush=True)
    upsert_hudi(accepted, root, SILVER_DELAYS, key="event_id", ordering="kafka_offset")
    silver.unpersist()
    rows = latest_simulated_rows(s, root, dataset)
    days = rows.groupBy("service_date").count().orderBy("service_date").collect()
    print("DATASET", days, split_service_dates(r.service_date for r in days), flush=True)
    assert sum(r["count"] for r in days) == count
finally:
    s.stop()
