"""Run in the existing scheduler with python -B, without executing any Spark job."""
import os
import sys
from unittest.mock import patch

sys.path.insert(0, "/opt/airflow/dags")
sys.path.insert(0, "/opt/airflow/dags/business")
from airflow.exceptions import AirflowException
import il14_workflows as workflows
from il14_daily_historical import dag
from il14_lib import execute_spark


for workflow, cron in [(workflows.hourly, "10 * * * *"),
                       (workflows.ml, "0 2 * * *"), (dag, "0 12 * * *")]:
    assert workflow.max_active_runs == 1 and not workflow.catchup
    assert workflow.is_paused_upon_creation and workflow.timetable.summary == cron
    for op in workflow.tasks:
        assert op.retries > 0 and op.execution_timeout and op.on_failure_callback
    print(workflow.dag_id, workflow.timetable.summary, workflow.task_ids)

for workflow, parent in [(workflows.hourly, "verify_gold"), (workflows.ml, "predict"),
                         (dag, "daily_report")]:
    refresh = workflow.get_task("refresh_grafana")
    assert refresh.pool == "il14_grafana_refresh"
    assert parent in refresh.upstream_task_ids

assert "evaluate" in workflows.ml.get_task("predict").upstream_task_ids
assert "check_dataset" in workflows.ml.get_task("train").upstream_task_ids
assert "gold_route_hours" in workflows.hourly.get_task("verify_gold").upstream_task_ids
assert not hasattr(workflows, "silver") and not hasattr(workflows, "stream")
with patch.dict(os.environ, IL14_ENVIRONMENT="test"), patch(
        "airflow.providers.ssh.hooks.ssh.SSHHook") as factory:
    command = factory.return_value.exec_ssh_client_command
    command.return_value = (0, b'IL14_RESULT={"x":42}\r\n', b"")
    assert execute_spark("report", "2026-11-16", "1") == {"x": 42}
    command.return_value = (1, b"", b"")
    try:
        execute_spark("report", "2026-11-16", "1")
    except AirflowException:
        pass
    else:
        raise AssertionError("Failed Spark command did not propagate")
print("Airflow DAG contracts and SSH status handling OK")
