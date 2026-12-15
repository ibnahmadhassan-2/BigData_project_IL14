"""Pure offline checks. Run python -B -m unittest discover -s airflow/tests."""
import runpy
import sys
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

AIRFLOW = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(AIRFLOW), str(AIRFLOW / "dags")]

from il14_lib import closed_hours, model_version, run_time
from il14_reporting import check_metrics, report


class OrchestrationTests(unittest.TestCase):
    def test_rehearsals(self):
        # Keep generated @once DAGs outside the scheduler's mounted folder.
        with TemporaryDirectory() as directory:
            root = Path(directory)
            target = root / ".validation/dags"
            target.mkdir(parents=True)
            (root / "dags").mkdir()
            (root / "local").mkdir()
            (root / ".env.local").touch()
            for name in ("local/rehearse.py", "dags/il14_daily_historical.py", "dags/il14_workflows.py"):
                (root / name).write_bytes((AIRFLOW / name).read_bytes())
            script = str(root / "local/rehearse.py")
            for name in ("silver", "kafka_silver"):
                with patch.object(sys, "argv", [script, name]), self.assertRaisesRegex(ValueError, "Unknown"):
                    runpy.run_path(script)
            self.assertFalse(list(target.iterdir()))
            for name, task in (("hourly", "verify_gold"), ("kafka_hourly", "verify_gold"),
                               ("ml", "check_dataset"), ("daily", "daily_report")):
                with patch.object(sys, "argv", [script, name]):
                    runpy.run_path(script)
                source = (target / f"once_{name}.py").read_text(encoding="utf8")
                compile(source, name, "exec")
                self.assertIn(f'dag_id="once_{name}"', source)
                self.assertIn(f"def {task}(", source)
                self.assertNotIn("def stream(", source)

    def test_utc_boundary(self):
        stamp = datetime(2026, 12, 31, 19, 10, tzinfo=timezone(timedelta(hours=-5)))
        self.assertEqual(closed_hours(stamp), ["2026-12-31T00:00:00Z", "2027-01-01T00:00:00Z"])

    def test_retry_identity(self):
        stamp = datetime(2026, 12, 12, 2, tzinfo=timezone.utc)
        for retry in [0, 1, 3]:
            ctx = {"logical_date": stamp, "data_interval_end": stamp + timedelta(hours=retry)}
            self.assertEqual(model_version("sim:demo-1", run_time(ctx)), "demo-1-20261212T020000Z")

    def test_invalid_dataset(self):
        for invalid in ("sim:", "sim:x/y", "sim:invalid--id", "sim:" + "a" * 111):
            with self.assertRaises(ValueError):
                model_version(invalid, datetime.now(timezone.utc))

    def test_weighted_report_and_coverage(self):
        fields = dict(early_visit_count=0, late_visit_count=0, p90_delay_seconds=20,
                      early_tolerance_seconds=60, late_tolerance_seconds=300)
        hours = [dict(fields, hour_start=datetime(2026, 11, 16, h), matched_visit_count=n,
                      on_time_visit_count=n, mean_delay_seconds=mean)
                 for h, n, mean in [(4, 1, 0), (5, 3, 20)]]
        counts = dict(candidate_visit_count=5, matched_visit_count=4)
        data = report("2026-11-16", "1", hours, counts)
        self.assertEqual(data["mean_delay_seconds"], 15)
        self.assertEqual(data["coverage_pct"], 80)
        self.assertEqual(data, report("2026-11-16", "1", hours[::-1], counts))
        with self.assertRaises(ValueError):
            report("2026-11-16", "1", hours * 2, counts)
        with self.assertRaises(ValueError):
            report("2026-11-16", "1", hours, dict(counts, matched_visit_count=3))

    def test_model_quality_gate(self):
        meta = dict(status="complete", model_version="v1", dataset_id="sim:a", train_rows=40,
                    holdout_rows=10, train_dates=list("1234"), holdout_dates=["5"],
                    metrics=dict(model_mae_seconds=4, zero_delay_baseline_mae_seconds=5))
        self.assertEqual(check_metrics(meta, "sim:a", "v1")["improvement_seconds"], 1)
        for invalid in [dict(meta, holdout_dates=["3"]), dict(meta, status="partial"),
                        dict(meta, metrics=dict(meta["metrics"], model_mae_seconds=float("nan")))]:
            with self.assertRaises(ValueError):
                check_metrics(invalid, "sim:a", "v1")
