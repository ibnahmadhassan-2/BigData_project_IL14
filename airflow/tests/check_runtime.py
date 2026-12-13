"""Exercise the runtime adapter without starting a JVM, Kafka query or writer."""
import os
import sys
from unittest.mock import patch

import airflow_jobs
from grafana.refresh_serving import refresh
from spark.position_serving import parse_db_credentials


def check(command, module, argv):
    with patch("runpy.run_module") as run, patch.object(sys, "argv", []):
        airflow_jobs.main(*command.split())
        run.assert_called_once_with(module, run_name="__main__")
        assert sys.argv == [module, *argv.split()], sys.argv


for source in ["positions", "mbta", "stops"]:
    check("stream " + source, "spark.stream", f"--source {source} --trigger available-now")
with patch.dict(os.environ, IL14_STREAM_MODE="continuous"):
    try:
        airflow_jobs.main("stream", "positions")
    except RuntimeError as error:
        assert "continuous" in str(error)
    else:
        raise AssertionError("Missing stream-mode guard")
check("hourly 2026-11-16T01:00:00Z 2026-11-17T01:00:00Z", "spark.route_hours",
      "--from-hour 2026-11-16T01:00:00Z --to-hour 2026-11-17T01:00:00Z --stop-input mbta")
check("train sim:demo demo-v1", "ml.train", "--source silver --dataset-id sim:demo --model-version demo-v1")
check("train mbta-observed observed-v1", "ml.train",
      "--source mbta-observed --dataset-id mbta-observed --model-version observed-v1")
check("predict observed-v1", "ml.predict", "--model-version observed-v1")
assert callable(refresh) and parse_db_credentials()["host"] == "il14-serving-test"
print("Runtime dispatch checks OK (mocked CLI calls)")
