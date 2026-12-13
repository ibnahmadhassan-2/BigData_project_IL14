"""From inside the lab only. Read source credentials from stdin without logging."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sys
import boto3
from scripts.common.minio_client import get_minio_client
from scripts.common.config import MINIO_ENDPOINT, MINIO_BUCKET
from targets import check_storage

check_storage(MINIO_ENDPOINT, MINIO_BUCKET)
dst = get_minio_client()
bucket = MINIO_BUCKET

source = json.load(sys.stdin)
src = boto3.client("s3", endpoint_url="http://host.docker.internal:9000", region_name="us-east-1",
                   aws_access_key_id=source["MINIO_ACCESS_KEY"], aws_secret_access_key=source["MINIO_SECRET_KEY"])
src.head_bucket(Bucket=bucket)
if bucket not in [b["Name"] for b in dst.list_buckets()["Buckets"]]:
    dst.create_bucket(Bucket=bucket)
elif "--resume" not in sys.argv:
    raise SystemExit("Refusing to seed an existing bucket")


def copy(obj):
    key = obj["Key"]
    if key.endswith("/"):
        return
    if key in present:
        if present[key] != obj["Size"]:
            raise ValueError("Destination size mismatch " + key)
        return
    if obj["Size"] == 0:
        dst.put_object(Bucket=bucket, Key=key, Body=b"")
        return
    data = src.get_object(Bucket=bucket, Key=key)
    body = data["Body"].read()
    dst.put_object(Bucket=bucket, Key=key, Body=body, Metadata=data["Metadata"],
                   ContentType=data["ContentType"], ContentMD5=base64.b64encode(hashlib.md5(body).digest()).decode())


present = {o["Key"]: o["Size"] for page in dst.get_paginator("list_objects_v2").paginate(Bucket=bucket)
           for o in page.get("Contents", [])}
for prefix in ("bronze/lamp/", "bronze/manifests/", "reference/gtfs/", "silver/mbta_observed_stop_delays_v1/",
               "gold/mbta_observed_", "models/delay_v1/mbta-observed-20261212T020000Z/",
               "gold/delay_predictions_v1/", "reports/daily/"):
    if "--model-only" in sys.argv and not prefix.startswith(("models/", "gold/delay_predictions", "reports/")):
        continue
    count = 0
    for page in src.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        objects = page.get("Contents", [])
        with ThreadPoolExecutor(max_workers=8 if not prefix.startswith(("reference/", "bronze/")) else 1) as pool:
            list(pool.map(copy, objects))
        count += len(objects)
    print(prefix, count, flush=True)
