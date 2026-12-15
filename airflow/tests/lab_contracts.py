"""Read the real Airflow 3 timetables. Run inside the lab via stdin."""
import os
import sys
from unittest.mock import patch

import pendulum
from airflow.exceptions import AirflowSkipException
from airflow.timetables.base import DataInterval, TimeRestriction
sys.path.insert(0, "/opt/airflow/dags/business")
import il14_workflows as w
from il14_daily_historical import dag

assert {obj.dag_id for obj in vars(w).values() if isinstance(obj, w.DAG)} == {
    "il14_hourly", "il14_ml"}
assert dag.dag_id == "il14_daily_historical"

for flow, stamp, minutes in [
    (w.hourly, "2026-12-12T01:10:00Z", 60),
    (w.ml, "2026-12-12T02:00:00Z", 1440),
    (dag, "2026-12-12T17:00:00Z", 1440),
    (dag, "2026-07-01T16:00:00Z", 1440),
]:
    start = pendulum.parse(stamp)
    info = flow.timetable.next_dagrun_info(
        last_automated_data_interval=DataInterval.exact(start),
        restriction=TimeRestriction(earliest=None, latest=None, catchup=True))
    assert info.run_after == start.add(minutes=minutes), info
    assert not flow.catchup and flow.max_active_runs == 1 and flow.is_paused_upon_creation
    for op in flow.tasks:
        assert op.retries > 0 and op.execution_timeout and op.on_failure_callback
    assert flow.get_task("refresh_grafana").pool == "il14_grafana_refresh"
    print(flow.dag_id, info.run_after, len(flow.tasks))

with patch.object(w, "get_current_context", return_value={"params":{"input_mode":"kafka"}}):
    for flag, prefix in [("true", ""), ("false", "kafka-")]:
        with patch.dict(os.environ, IL14_LAB_UNIFIED=flag):
            assert w.stage("hourly") == prefix + "hourly"
    verify = w.hourly.get_task("verify_gold").python_callable
    with patch.object(w, "execute_spark", return_value={"route_hours": 0}):
        try:
            verify(["start", "end"])
        except AirflowSkipException:
            pass
        else:
            raise AssertionError("Empty windows must skip publication")
    with patch.object(w, "execute_spark", return_value={"route_hours": 2}):
        assert verify(["start", "end"]) == {"route_hours": 2}

resolve = w.ml.get_task("resolve_model").python_callable
ctx = {"params": {"dataset_id": "mbta-observed"}, "run_id": "scheduled__test",
       "logical_date": pendulum.parse("2026-12-15T02:00:00Z")}
with patch.object(w, "get_current_context", return_value=ctx), patch("airflow.sdk.Variable.get") as get:
    for invalid in (None, "mbta-observed", "sim:bad/id"):
        get.return_value = invalid
        try:
            resolve()
        except ValueError:
            pass
        else:
            raise AssertionError("Invalid scheduled dataset accepted")
    get.return_value = "sim:demo"
    assert resolve() == {"dataset": "sim:demo", "version": "demo-20261215T020000Z"}
    get.assert_called_with("il14_sim_dataset", default=None)
print("LAB CONTRACTS OK")
