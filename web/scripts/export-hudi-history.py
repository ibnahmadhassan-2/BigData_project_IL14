"""Build a bounded, read-only Hudi Time Travel bundle for the tracker."""
import argparse
import itertools
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from tempfile import NamedTemporaryFile

from pyspark import StorageLevel
from pyspark.sql import Window
from pyspark.sql import functions as F

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
from spark.storage import SILVER_POSITIONS, session, storage_root
from spark.observed_route_hours import GOLD_OBSERVED_HOURLY

POSITIONS = {
    "id": "positions", "name": "Vehicle positions", "layer": "Silver", "path": SILVER_POSITIONS,
    "columns": [
        ("vehicle_id", "Vehicle"), ("route_id", "Route"), ("vehicle_timestamp", "GPS timestamp"),
        ("latitude", "Latitude"), ("longitude", "Longitude"),
    ],
}
PUNCTUALITY = {
    "id": "punctuality", "name": "Observed route punctuality", "layer": "Gold", "path": GOLD_OBSERVED_HOURLY,
    "columns": [
        ("route_id", "Route"), ("service_date", "Service date"), ("hour_start", "Hour"),
        ("matched_visit_count", "Matched arrivals"), ("on_time_pct", "On time %"),
        ("median_delay_seconds", "Median delay (s)"), ("p90_delay_seconds", "P90 delay (s)"),
    ],
}


def timeline(spark, uri):
    jvm = spark.sparkContext._jvm
    conf = jvm.org.apache.hudi.storage.hadoop.HadoopStorageConfiguration(spark.sparkContext._jsc.hadoopConfiguration())
    table = jvm.org.apache.hudi.common.table.HoodieTableMetaClient.builder().setConf(conf).setBasePath(uri).build()
    active = table.getActiveTimeline()
    writes = active.getCommitsTimeline().filterCompletedInstants().getInstants()
    cleaners = active.getCleanerTimeline().filterCompletedInstants()
    latest_clean = cleaners.lastInstant()
    floor = cleaners.readCleanMetadata(latest_clean.get()).getEarliestCommitToRetain() if latest_clean.isPresent() else None
    return table, writes, floor or None, latest_clean.get().requestedTime() if latest_clean.isPresent() else None


def reader(spark, route, columns):
    def project(frame):
        if route:
            frame = frame.where(F.col("route_id") == route)
        return frame.select(
            F.col("_hoodie_record_key").alias("key"),
            F.col("_hoodie_commit_time").alias("recordCommit"),
            F.struct(*(F.col(name) for name, _ in columns)).alias("values"),
        )
    return project


def compare(before, after, samples):
    old = before.select("key", F.col("values").alias("before"))
    new = after.select("key", F.col("values").alias("after"))
    changes = (old.join(new, "key", "full")
        .withColumn("kind", F.when(F.col("before").isNull(), "added")
                    .when(F.col("after").isNull(), "removed")
                    .when(~F.col("before").eqNullSafe(F.col("after")), "updated"))
        .where(F.col("kind").isNotNull())
        .persist(StorageLevel.DISK_ONLY))
    try:
        counts = dict((row.kind, row["count"]) for row in changes.groupBy("kind").count().collect())
        return {
            "added": counts.get("added", 0), "removed": counts.get("removed", 0), "updated": counts.get("updated", 0),
            "examples": [json.loads(row) for row in changes
                         .withColumn("_sample", F.row_number().over(Window.partitionBy("kind").orderBy("key")))
                         .where(F.col("_sample") <= samples).drop("_sample")
                         .orderBy("kind", "key").toJSON().collect()],
        }
    finally:
        changes.unpersist()


def snapshot_unavailable(error):
    message = str(error).lower()
    return any(marker in message for marker in (
        "cleaner cleaned", "cleaned up", "has been cleaned", "filenotfoundexception",
        "sparkfilenotfoundexception", "is older than the oldest",
    ))


def export_table(spark, root, spec, options):
    uri = root + "/" + spec["path"]
    table, writes, retention_floor, latest_clean = timeline(spark, uri)
    commits = [{
        "instant": item.requestedTime(), "completed": item.getCompletionTime(),
        "action": item.getAction(), "status": "history",
    } for item in writes]
    commits.sort(key=lambda item: item["instant"], reverse=True)
    project = reader(spark, options.route, spec["columns"])
    metadata = "false" if options.local_root else "true"
    frames = {}
    result = {
        **spec, "tableType": table.getTableConfig().getTableType().name(),
        "timelineTimezone": table.getTableConfig().getTimelineTimezone().name(),
        "activeCommitCount": len(commits), "cleanerFloor": retention_floor, "lastClean": latest_clean,
        "commits": commits[:60], "comparisons": [], "incremental": None,
    }
    try:
        attempts = 0
        for commit in result["commits"]:
            instant = commit["instant"]
            if retention_floor and instant < retention_floor:
                commit["status"] = "expired"
            elif len(frames) < options.snapshots and attempts < options.snapshots + 2:
                attempts += 1
                frame = None
                try:
                    frame = project(spark.read.format("hudi").option("hoodie.enable.data.skipping", "false")
                                    .option("hoodie.metadata.enable", metadata)
                                    .option("as.of.instant", instant).load(uri)).persist(StorageLevel.DISK_ONLY)
                    commit["total"] = frame.count()
                    commit["rows"] = [json.loads(row) for row in frame.orderBy(F.desc("recordCommit"), "key")
                                      .limit(options.samples).toJSON().collect()]
                except Exception as error:
                    if frame is not None:
                        frame.unpersist()
                    if not snapshot_unavailable(error):
                        raise
                    commit["status"] = "unavailable"
                    continue
                commit["status"] = "verified"
                frames[instant] = frame
                print(f"{spec['id']} {instant}: {commit['total']} snapshot rows", flush=True)

        for before, after in itertools.combinations(sorted(frames), 2):
            changes = compare(frames[before], frames[after], options.samples)
            result["comparisons"].append({"before": before, "after": after, **changes})

        completed = sorted((item["completed"], item["instant"]) for item in result["commits"]
                           if item["instant"] in frames and item["completed"])
        if len(completed) >= 2:
            (start, before), (end, after) = completed[0], completed[-1]
            try:
                incremental = project(spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental")
                    .option("hoodie.metadata.enable", metadata)
                    .option("hoodie.datasource.read.begin.instanttime", start)
                    .option("hoodie.datasource.read.end.instanttime", end)
                    .option("hoodie.datasource.read.incr.fallback.fulltablescan", "false").load(uri))
                # Keep the Hudi commit field in the scan. A count-only plan can prune it
                # before the incremental reader applies its instant filter.
                by_commit = [row.asDict() for row in incremental.groupBy("recordCommit").count().orderBy("recordCommit").collect()]
                result["incremental"] = {
                    "before": before, "after": after, "start": start, "end": end,
                    "total": sum(row["count"] for row in by_commit), "byCommit": by_commit,
                    "rows": [json.loads(row) for row in incremental.orderBy(F.desc("recordCommit"), "key")
                              .limit(options.samples).toJSON().collect()],
                }
            except Exception as error:
                print(f"{spec['id']}: optional Hudi incremental query unavailable ({type(error).__name__})", file=sys.stderr)
        return result
    finally:
        for frame in frames.values():
            frame.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", choices=("positions", "punctuality"), action="append")
    parser.add_argument("--snapshots", type=int, choices=range(2, 6), default=3)
    parser.add_argument("--samples", type=int, choices=range(1, 26), default=12)
    parser.add_argument("--route", help="Restrict snapshot totals and comparisons to one route ID")
    parser.add_argument("--local-root", type=Path, help="Read an existing local Hudi lakehouse instead of MinIO")
    parser.add_argument("--output", type=Path, default=REPO / "web" / ".data" / "hudi-history.json")
    options = parser.parse_args()
    if options.local_root is not None and not options.local_root.is_dir():
        parser.error("--local-root must point to an existing lakehouse directory")
    root = str(options.local_root.resolve()) if options.local_root is not None else storage_root(None)
    spark = session("Tracker Hudi Time Travel export", root)
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    try:
        selected = [spec for spec in (POSITIONS, PUNCTUALITY) if not options.table or spec["id"] in options.table]
        tables = [export_table(spark, root, spec, options) for spec in selected]
    finally:
        spark.stop()
    if any(not any(commit["status"] == "verified" for commit in table["commits"]) for table in tables):
        raise ValueError("No verified snapshots for at least one selected table. Preserving the previous export.")
    bundle = {"version": 1, "exportedAt": datetime.now(timezone.utc).isoformat(), "route": options.route, "tables": tables}
    options.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(mode="w", encoding="utf8", dir=options.output.parent, delete=False) as output:
        partial = Path(output.name)
        try:
            json.dump(bundle, output, ensure_ascii=False, allow_nan=False)
            output.close()
            partial.chmod(0o644)
            partial.replace(options.output)
        finally:
            partial.unlink(missing_ok=True)
    print(f"Exported {len(tables)} Hudi tables to {options.output}")


if __name__ == "__main__":
    main()
