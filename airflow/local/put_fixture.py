"""Write the two local file-stream inputs only to the disposable storage."""
import json
import sys
from scripts.common.minio_client import get_minio_client
from scripts.common.config import MINIO_ENDPOINT, MINIO_BUCKET
from targets import check_storage
check_storage(MINIO_ENDPOINT, MINIO_BUCKET)
client = get_minio_client()
if client.list_objects_v2(Bucket=MINIO_BUCKET, Prefix="fixtures/")["KeyCount"]:
    raise SystemExit("Fixture already staged")
position, pair = json.load(sys.stdin)


def event(topic, offset, key, value):
    return json.dumps(dict(topic=topic, offset=offset, key=key, value=json.dumps(value))) + "\n"


for offset in (0, 1):
    client.put_object(Bucket=MINIO_BUCKET, Key=f"fixtures/positions/{offset}.json",
                      Body=event("positions_vehicules", offset, position["vehicle_id"], position).encode())
key = pair["schedule"]["schedule_id"]
client.put_object(Bucket=MINIO_BUCKET, Key="fixtures/mbta/0.json", Body=(
    event("horaires_theoriques", 0, key, pair["schedule"]) +
    event("predictions_arrets", 0, key, pair["prediction"])).encode())
