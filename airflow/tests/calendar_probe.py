"""Two scheduler-only checks. Bounded to exactly one past tick per timetable."""
import os
from airflow.timetables.trigger import CronTriggerTimetable

import pendulum
from airflow.sdk import DAG, get_current_context, task

if os.getenv("IL14_ENVIRONMENT") != "lab":
    raise RuntimeError("Calendar check outside lab")
# Avoid importing business DAG objects into a second discovery file.
# lab_contracts.py independently verifies the corresponding business schedules.


@task
def verify_tick(expected):
    ctx = get_current_context()
    if ctx["logical_date"] != pendulum.parse(expected):
        raise ValueError("Incorrect scheduled date")
    return expected


def probe(name, cron, zone, stamp):
    tick = pendulum.parse(stamp)
    with DAG(dag_id="calendar_" + name, schedule=CronTriggerTimetable(cron, timezone=zone),
             start_date=tick, end_date=tick.add(seconds=1), catchup=True,
             is_paused_upon_creation=False, max_active_runs=1) as check:
        verify_tick(stamp)
    return check


daily_check = probe("il14_daily_historical", "0 12 * * *", "America/New_York", "2026-11-17T17:00:00Z")
ml_check = probe("il14_ml", "0 2 * * *", "UTC", "2026-12-12T02:00:00Z")
