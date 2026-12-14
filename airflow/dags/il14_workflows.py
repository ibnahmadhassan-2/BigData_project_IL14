"""IL14 live Silver, closed-hour Gold and versioned MLlib workflows."""
import os
import sys
from pathlib import Path
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.timetables.trigger import CronTriggerTimetable

# Airflow 3 also loads this file by absolute path in "dags test".
if str(Path(__file__).parent) not in sys.path:
    sys.path.append(str(Path(__file__).parent))

from il14_lib import (DATASET, DEFAULTS, REFRESH_POOL, SPARK_POOL, closed_hours,
                      execute_spark, model_version, run_time)


def workflow(name, cron, **kwargs):
    return DAG(dag_id=name, start_date=pendulum.datetime(2026, 11, 17, tz="UTC"),
               schedule=CronTriggerTimetable(cron, timezone="UTC"),
               catchup=False, max_active_runs=1, is_paused_upon_creation=True,
               default_args=DEFAULTS, tags=["il14", "student-b"], **kwargs)


def unified():
    return os.getenv("IL14_LAB_UNIFIED", "false").lower() == "true"


def stage(name):
    if unified():
        return name
    if os.getenv("IL14_ENVIRONMENT") == "lab" and get_current_context()["params"].get("input_mode") == "kafka":
        return "kafka-" + name
    return name


@task(pool=SPARK_POOL)
def stream(source):
    fixture = (os.getenv("IL14_ENVIRONMENT") == "lab" and
               get_current_context()["params"].get("input_mode") == "fixture")
    if fixture and unified():
        raise ValueError("File fixtures require a split laboratory")
    if fixture:
        execute_spark("stream", source, "fixture")
    else:
        execute_spark(stage("stream"), source)


@task(pool=REFRESH_POOL)
def refresh_grafana(version=""):
    execute_spark(stage("refresh"), version)


silver_params = {}
if os.getenv("IL14_ENVIRONMENT") == "lab":
    silver_params["input_mode"] = Param("kafka", type="string", enum=["kafka"] if unified() else ["kafka", "fixture"])

with workflow("il14_silver", "* * * * *", params=silver_params) as silver:
    positions = stream.override(task_id="positions", retry_delay=timedelta(seconds=30))("positions")
    mbta = stream.override(task_id="mbta")("mbta")
    positions >> mbta
    if os.getenv("IL14_ENABLE_STOPS", "false").lower() == "true":
        mbta >> stream.override(task_id="stops")("stops")


with workflow("il14_hourly", "10 * * * *", params=silver_params) as hourly:
    @task
    def closed_window():
        return closed_hours(run_time(get_current_context()))

    @task(pool=SPARK_POOL)
    def gold_route_hours(window):
        execute_spark(stage("hourly"), *window)

    @task(pool=SPARK_POOL)
    def verify_gold(window):
        from airflow.exceptions import AirflowSkipException
        checked = execute_spark(stage("verify-hourly"), *window)
        if checked["route_hours"] == 0:
            raise AirflowSkipException("Silver available but no arrivals in the closed window")
        return checked

    window = closed_window()
    gold_route_hours(window) >> verify_gold(window) >> refresh_grafana()


with workflow("il14_ml", "0 2 * * *", params={
    "dataset_id": Param(os.getenv("IL14_DATASET_ID", "mbta-observed"),
                        type="string", pattern=DATASET, maxLength=110)
}) as ml:
    @task
    def resolve_model():
        ctx = get_current_context()
        dataset = ctx["params"]["dataset_id"]
        if os.getenv("IL14_ENVIRONMENT") == "lab" and ctx["run_id"].startswith("scheduled__"):
            from airflow.sdk import Variable
            # Never train on observations implicitly for a scheduled simulator run.
            dataset = Variable.get("il14_sim_dataset", default=None)
            if not dataset or not dataset.startswith("sim:"):
                raise ValueError("Set il14_sim_dataset to a validated sim:<run-id> before activation")
        return {"dataset": dataset, "version": model_version(dataset, run_time(ctx))}

    @task(pool=SPARK_POOL)
    def check_dataset(model):
        execute_spark("gate", model["dataset"], model["version"])

    @task(pool=SPARK_POOL)
    def train(model):
        execute_spark("train", model["dataset"], model["version"])

    @task(pool=SPARK_POOL)
    def evaluate(model):
        return execute_spark("evaluate", model["dataset"], model["version"])

    @task(pool=SPARK_POOL)
    def predict(model):
        execute_spark("predict", model["version"])
        return model["version"]

    model = resolve_model()
    scored = predict(model)
    check_dataset(model) >> train(model) >> evaluate(model) >> scored
    refresh_grafana(scored)
