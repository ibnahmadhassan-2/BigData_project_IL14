"""Export a bounded observed Gold snapshot for the local website."""
import argparse
import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark.sql import functions as F

repo = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(repo))

from spark.observed_route_hours import GOLD_OBSERVED_HOURLY
from spark.storage import read_hudi_snapshot, session, storage_root


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--from-date", required=True, type=date.fromisoformat)
    parser.add_argument("--to-date", required=True, type=date.fromisoformat)
    parser.add_argument("--local-root", type=Path, help="Read a local lakehouse instead of MinIO")
    args = parser.parse_args()
    if args.to_date < args.from_date or (args.to_date - args.from_date).days > 30:
        parser.error("Choose an inclusive date range of at most 31 days")

    root = storage_root(args.local_root)
    table = f"{root}/{GOLD_OBSERVED_HOURLY}"
    spark = session("IL14 website observed-performance export", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        hours = (
            read_hudi_snapshot(spark, table)
            .where(F.col("service_date").between(args.from_date, args.to_date))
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
        )
        rows = [row.asDict() for row in hours.collect()]
        if not rows:
            raise ValueError("No observed Gold rows in the requested date range")

        output = repo / "web" / ".data" / "observed-performance.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        with NamedTemporaryFile("w", encoding="utf-8", dir=output.parent, delete=False) as handle:
            json.dump({"exportedAt": datetime.now(timezone.utc).isoformat(), "hours": rows}, handle, separators=(",", ":"))
        Path(handle.name).replace(output)
        print(f"Exported {len(rows)} route-hour rows covering {len({row['routeId'] for row in rows})} routes")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
