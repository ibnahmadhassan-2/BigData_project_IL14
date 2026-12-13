"""Shared local orchestration policy. No network calls during DAG parsing."""
import logging
import re
import shlex
from datetime import timedelta, timezone
from pathlib import Path

REFRESH_POOL = "il14_grafana_refresh"
SPARK_POOL = "il14_spark"
DATASET = r"^(mbta-observed|sim:[a-z0-9]+(?:-[a-z0-9]+)*)$"


def alert(context):
    ti = context["ti"]
    logging.error("IL14_FAILURE dag=%s task=%s run=%s", ti.dag_id, ti.task_id, ti.run_id)


DEFAULTS = dict(owner="student-b", retries=2, retry_delay=timedelta(minutes=2),
                execution_timeout=timedelta(minutes=50), on_failure_callback=alert)


def run_time(ctx):
    # Scheduled runs use a trigger timetable with zero interval.
    stamp = ctx.get("logical_date") or ctx.get("data_interval_end") or ctx["dag_run"].run_after
    return stamp.astimezone(timezone.utc)


def closed_hours(stamp):
    end = stamp.astimezone(timezone.utc).replace(minute=0, second=0, microsecond=0)
    return [(end - timedelta(hours=h)).strftime("%Y-%m-%dT%H:00:00Z") for h in (24, 0)]


def model_version(dataset, stamp):
    if not re.fullmatch(DATASET, dataset) or len(dataset) > 110:
        raise ValueError("Expected mbta-observed or sim:<run-id>")
    return dataset.removeprefix("sim:") + "-" + stamp.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def execute_spark(*args):
    from airflow.exceptions import AirflowException
    import os
    if os.getenv("IL14_ENVIRONMENT") == "lab":
        import json
        import socket
        with socket.socket(socket.AF_UNIX) as client:
            client.settimeout(2650)
            client.connect("/run/il14/spark.sock")
            client.sendall(json.dumps(args).encode() + b"\n")
            with client.makefile("rb") as response:
                code, output = json.loads(response.readline())
        if code:
            raise AirflowException(f"IL14 {args[0]} failed with status {code}. See spark container logs.")
        for line in reversed(output.splitlines()):
            if line.startswith("IL14_RESULT="):
                return json.loads(line.partition("=")[2])
        return None

    from airflow.providers.ssh.hooks.ssh import SSHHook

    hook = SSHHook(remote_host="spark-runtime", username="spark",
                   key_file=str(Path.home() / ".ssh/il14_spark_key"),
                   conn_timeout=30, cmd_timeout=2700)
    hook.no_host_key_check = False
    hook.allow_host_key_change = False
    # The two pools share a JVM budget. Keep the lock until the remote process exits.
    command = "cd /app && exec " + shlex.join([
        "flock", "-w", "600", "/home/spark/.il14.lock",
        "timeout", "-k", "30", "1980", "python", "-m", "airflow_jobs", *args,
    ])
    with hook.get_conn() as client:
        status, out, _ = hook.exec_ssh_client_command(client, command, True, None, 2700)
    if status:
        raise AirflowException(f"IL14 {args[0]} failed with exit code {status}")
    for line in reversed(out.decode(errors="replace").splitlines()):
        if line.startswith("IL14_RESULT="):
            import json
            return json.loads(line.partition("=")[2])
