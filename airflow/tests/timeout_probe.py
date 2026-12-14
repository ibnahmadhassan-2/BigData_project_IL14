"""Lab only. Copy to .validation/dags to prove timeout and terminal failure alert."""
import os
import sys
import time
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, task

if os.environ.get("IL14_ENVIRONMENT") != "lab":
    raise RuntimeError("Only for the isolated scheduler")
sys.path.insert(0, "/opt/airflow/dags/business")
from il14_lib import alert

with DAG("once_timeout_probe", start_date=pendulum.datetime(2026, 11, 22, tz="UTC"),
         schedule="@once", catchup=False, is_paused_upon_creation=False) as dag:
    @task(retries=0, execution_timeout=timedelta(seconds=3), on_failure_callback=alert)
    def timeout_only():
        time.sleep(25)
    timeout_only()
