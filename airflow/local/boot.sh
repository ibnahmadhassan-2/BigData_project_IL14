#!/bin/bash
set -eu
umask 077
if [ "${IL14_LAB_UNIFIED:-false}" = true ]; then
python - <<'PY'
from scripts.common.config import MINIO_BUCKET, MINIO_ENDPOINT
from scripts.common.minio_client import get_minio_client, bucket_exists
from targets import check_storage
check_storage(MINIO_ENDPOINT, MINIO_BUCKET)
client = get_minio_client()
if not bucket_exists(client):
    client.create_bucket(Bucket=MINIO_BUCKET)
PY
fi
airflow db migrate
airflow pools set il14_spark 1 "Local Spark"
airflow pools set il14_grafana_refresh 1 "Local serving"
python -c 'import os,json;json.dump({"admin":os.environ["LAB_UI"]},open("/opt/airflow/passwords.json","w"))'
airflow api-server --workers 1 &
airflow dag-processor &
airflow scheduler &
wait -n
exit 1
