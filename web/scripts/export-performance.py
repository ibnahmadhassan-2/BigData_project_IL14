"""Export a bounded observed Gold snapshot for the local website."""
import argparse
import json
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import functions as F

repo = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(repo))

from spark.observed_route_hours import GOLD_OBSERVED_HOURLY
from spark.storage import read_hudi_snapshot, session, storage_root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-date", type=date.fromisoformat)
    parser.add_argument("--to-date", type=date.fromisoformat)
    parser.add_argument("--latest-days", type=int, choices=range(1, 32),
                        help="Export a window ending on the latest service date in Gold")
    parser.add_argument("--local-root", type=Path, help="Read a local lakehouse instead of MinIO")
    parser.add_argument("--output", type=Path, default=repo / "web" / ".data" / "observed-performance.json")
    args = parser.parse_args()
    explicit_dates = args.from_date is not None and args.to_date is not None
    if (args.latest_days is not None and (args.from_date is not None or args.to_date is not None)) or (
        args.latest_days is None and not explicit_dates
    ):
        parser.error("Use either --latest-days or both --from-date and --to-date")
    if args.from_date and (args.to_date < args.from_date or (args.to_date - args.from_date).days > 30):
        parser.error("Choose an inclusive date range of at most 31 days")

    root = storage_root(args.local_root)
    table = f"{root}/{GOLD_OBSERVED_HOURLY}"
    spark = session("IL14 website observed-performance export", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        snapshot = read_hudi_snapshot(spark, table)
        start, end = args.from_date, args.to_date
        if args.latest_days:
            end = snapshot.agg(F.max("service_date")).first()[0]
            if end is None:
                raise ValueError("Observed Gold contains no service dates")
            if isinstance(end, str):
                end = date.fromisoformat(end)
            start = end - timedelta(days=args.latest_days - 1)
        hours = (
            snapshot.where(F.col("service_date").between(start, end))
            .select(
                F.col("route_id").alias("routeId"),
                F.col("service_date").cast("string").alias("serviceDate"),
                F.date_format("hour_start", "yyyy-MM-dd'T'HH:mm:ss'Z'").alias("hourStart"),
                F.col("matched_visit_count").alias("matched"),
                F.col("early_visit_count").alias("early"),
                F.col("on_time_visit_count").alias("onTime"),
                F.col("late_visit_count").alias("late"),
                F.col("median_delay_seconds").alias("median"),
                F.col("p90_delay_seconds").alias("p90"),
                F.col("early_tolerance_seconds").alias("earlyTolerance"),
                F.col("late_tolerance_seconds").alias("lateTolerance"),
            )
            .orderBy("routeId", "serviceDate", "hourStart")
            .limit(50_001)
        )
        rows = [row.asDict() for row in hours.collect()]
        if not rows:
            raise ValueError("No observed Gold rows in the requested date range")
        if len(rows) > 50_000:
            raise ValueError("Observed Gold export exceeds 50,000 route-hours; use a shorter date window")

        output = args.output
        output.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile("w", encoding="utf-8", dir=output.parent, delete=False) as handle:
            partial = Path(handle.name)
            try:
                json.dump({"exportedAt": datetime.now(timezone.utc).isoformat(), "hours": rows},
                          handle, separators=(",", ":"), allow_nan=False)
                handle.close()
                partial.chmod(0o644)
                partial.replace(output)
            finally:
                partial.unlink(missing_ok=True)
        print(f"Exported {len(rows)} route-hour rows covering {len({row['routeId'] for row in rows})} routes")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
