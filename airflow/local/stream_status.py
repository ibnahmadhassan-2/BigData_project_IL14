"""Read committed Kafka offsets and completed Silver Hudi writes in the split lab."""
import json
import os

from scripts.common.config import MINIO_ENDPOINT
from scripts.common.minio_client import get_minio_client
from targets import check_storage

BUCKET = "il14-kafka-test"
check_storage(MINIO_ENDPOINT, BUCKET)
if os.getenv("IL14_LAB_UNIFIED", "").lower() != "false":
    raise RuntimeError("Expected the split laboratory")
client = get_minio_client()


def read(key):
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def keys(prefix):
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=prefix)
    for page in pages:
        for obj in page.get("Contents", []):
            if obj["Size"]:
                yield obj["Key"]


for source in ("vehicle_positions_v1", "mbta_live_v1"):
    root = f"checkpoints/silver/{source}/"
    query = json.loads(read(root + "metadata"))["id"]
    commits = sorted(int(k.split("/")[-1]) for k in keys(root + "commits/")
                     if k.split("/")[-1].isdigit())
    if not commits:
        raise RuntimeError(f"No completed batch for {source}")
    for batch in commits[-2:]:
        # A single Kafka source per query, including the two-topic MBTA subscription.
        lines = read(root + f"offsets/{batch}").splitlines()
        offsets = json.loads(lines[-1])
        print(source, query, batch, {t: sum(parts.values()) for t, parts in offsets.items()})

for table in ("vehicle_positions_v1", "mbta_schedules_v1", "mbta_predictions_v1",
              "mbta_stop_delays_v1"):
    timeline = f"silver/{table}/.hoodie/timeline/"
    latest = max((k for k in keys(timeline) if k.endswith(".commit")), default=None)
    if not latest:
        raise RuntimeError(f"No completed Hudi commit for {table}")
    print(table, latest.split("/")[-1])
