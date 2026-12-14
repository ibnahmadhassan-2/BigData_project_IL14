import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pendulum
from airflow.exceptions import AirflowException, AirflowFailException
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

# Airflow 3 also loads this file by absolute path in "dags test".
if str(Path(__file__).parent) not in sys.path:
    sys.path.append(str(Path(__file__).parent))

from il14_lib import DEFAULTS, REFRESH_POOL, SPARK_POOL, execute_spark

MBTA = "America/New_York"


def bronze_config():
    from scripts.common.config import MINIO_ENDPOINT, MINIO_BUCKET
    if os.environ.get("IL14_ENVIRONMENT") == "lab":
        from targets import check_storage
    else:
        from scripts.common.historical_targets import check_storage
    check_storage(MINIO_ENDPOINT, MINIO_BUCKET)


with DAG(
    dag_id="il14_daily_historical",
    start_date=pendulum.datetime(2026, 11, 17, 12, tz=MBTA),
    schedule=CronTriggerTimetable("0 12 * * *", timezone=MBTA),
    catchup=False, max_active_runs=1, is_paused_upon_creation=True,
    default_args=DEFAULTS,
    params={"route_id": Param(os.environ.get("IL14_ROUTE_ID", "1"), type="string",
                              pattern="^[A-Za-z0-9_-]{1,32}$")},
    tags=["il14", "historical", "bronze", "silver", "gold", "grafana"],
) as dag:

    @task
    def resolve_service_date():
        ctx = get_current_context()
        override = (ctx["dag_run"].conf or {}).get("service_date")
        if override is not None:
            return date.fromisoformat(override).isoformat()
        end = ctx.get("data_interval_end") or ctx["dag_run"].run_after
        return (end.astimezone(ZoneInfo(MBTA)).date() - timedelta(days=1)).isoformat()

    @task(retries=24, retry_delay=timedelta(hours=1), execution_timeout=timedelta(minutes=3))
    def wait_for_lamp(service_date):
        import requests
        from scripts.bronze.historical_pipeline import BASE_URL, load_manifest
        from scripts.common.minio_client import get_minio_client

        bronze_config()
        if load_manifest(get_minio_client(), date.fromisoformat(service_date)) is not None:
            return
        url = f"{BASE_URL}/bus_vehicle_events/{service_date.replace('-', '')}.parquet"
        response = requests.head(url, timeout=30, allow_redirects=True)
        if response.status_code == 404:
            raise AirflowException(f"LAMP unavailable for {service_date}")
        if 400 <= response.status_code < 500 and response.status_code not in (408, 429):
            raise AirflowFailException(f"LAMP returned HTTP {response.status_code}")
        response.raise_for_status()

    @task
    def ingest_bronze(service_date):
        from scripts.bronze.historical_pipeline import run_pipeline
        bronze_config()
        day = date.fromisoformat(service_date)
        return run_pipeline(day, day)[0]

    @task(pool=SPARK_POOL)
    def spark_silver_observed(manifest):
        day = manifest["service_date"]
        execute_spark("silver", day, get_current_context()["params"]["route_id"],
                      manifest["lamp"]["uri"], manifest["gtfs"]["uri"])
        return day

    @task(pool=SPARK_POOL)
    def spark_gold_observed(service_date):
        execute_spark("gold", service_date, get_current_context()["params"]["route_id"])
        return service_date

    @task(pool=SPARK_POOL)
    def daily_report(service_date, manifest):
        from scripts.common.config import MINIO_BUCKET
        from scripts.common.minio_client import get_minio_client

        bronze_config()
        route = get_current_context()["params"]["route_id"]
        report = execute_spark("report", service_date, route)
        if not report or report["service_date"] != service_date or report["route_id"] != route:
            raise AirflowException("Invalid report scope")
        report["sources_sha256"] = {name: manifest[name]["sha256"] for name in ("lamp", "gtfs")}
        key = f"reports/daily/service_date={service_date}/route_id={route}/report.json"
        body = json.dumps(report, indent=2, sort_keys=True, allow_nan=False).encode()
        client = get_minio_client()
        client.put_object(Bucket=MINIO_BUCKET, Key=key, Body=body, ContentType="application/json")
        if client.get_object(Bucket=MINIO_BUCKET, Key=key)["Body"].read() != body:
            raise AirflowException("Daily report read-back failed")
        return key

    @task(pool=REFRESH_POOL)
    def refresh_grafana(service_date):
        execute_spark("observed-refresh", service_date, get_current_context()["params"]["route_id"])

    day = resolve_service_date()
    bronze = ingest_bronze(day)
    wait_for_lamp(day) >> bronze
    gold = spark_gold_observed(spark_silver_observed(bronze))
    daily_report(gold, bronze) >> refresh_grafana(gold)
