"""Read the real Airflow 3 timetables. Run inside the lab via stdin."""
import os
import sys
from unittest.mock import patch

import pendulum
from airflow.timetables.base import DataInterval, TimeRestriction
sys.path.insert(0, "/opt/airflow/dags/business")
import il14_workflows as w
from il14_daily_historical import dag

for flow, stamp, minutes in [
    (w.silver, "2026-12-12T01:00:00Z", 1),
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
    if flow is not w.silver:
        assert flow.get_task("refresh_grafana").pool == "il14_grafana_refresh"
    print(flow.dag_id, info.run_after, len(flow.tasks))

with patch.object(w, "get_current_context", return_value={"params":{"input_mode":"kafka"}}):
    for flag, prefix in [("true", ""), ("false", "kafka-")]:
        with patch.dict(os.environ, IL14_LAB_UNIFIED=flag):
            assert w.stage("hourly") == prefix + "hourly"
print("LAB CONTRACTS OK")
