"""Snapshot only the reporting dependencies into the lab Kafka test bucket."""
from scripts.common.minio_client import get_minio_client
from scripts.common.config import MINIO_BUCKET, MINIO_ENDPOINT
from targets import check_storage
from concurrent.futures import ThreadPoolExecutor

check_storage(MINIO_ENDPOINT, MINIO_BUCKET)
c = get_minio_client()
dest = "il14-kafka-test"
if dest in {b["Name"] for b in c.list_buckets()["Buckets"]}:
    raise SystemExit("Kafka bucket already initialized, no changes")
c.create_bucket(Bucket=dest)


def copy(key):
    c.copy_object(Bucket=dest, Key=key, CopySource={"Bucket": MINIO_BUCKET, "Key": key})


for prefix in ("gold/mbta_observed_", "gold/delay_predictions_v1/", "models/delay_v1/"):
    keys = [x["Key"] for page in c.get_paginator("list_objects_v2").paginate(Bucket=MINIO_BUCKET, Prefix=prefix)
            for x in page.get("Contents", []) if not x["Key"].endswith("/")]
    if not keys:
        raise ValueError("Missing " + prefix)
    with ThreadPoolExecutor(max_workers=4) as executor:
        list(executor.map(copy, keys))
    print(prefix, len(keys))
