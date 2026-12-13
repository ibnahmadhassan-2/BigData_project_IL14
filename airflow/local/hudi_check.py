"""Validate commits, two upserts, incremental reads, and fixture results on lab S3A."""
import sys
import os
from uuid import uuid4
from targets import check_storage
from spark.storage import session, storage_root, read_hudi_snapshot, upsert_hudi, hadoop_path

check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
root = storage_root(None)
spark = session("IL14 isolated Hudi proof", root)
spark.sparkContext.setLogLevel("ERROR")


def timeline(uri):
    fs, path = hadoop_path(spark, uri + "/.hoodie/timeline")
    return sorted(f.getPath().getName() for f in fs.listStatus(path)
                  if f.getPath().getName().endswith(".commit"))


try:
    table = "validation/probe_" + uuid4().hex[:10]
    uri = root + "/" + table
    for values in [[("a", 1), ("b", 1)], [("a", 2)]]:
        upsert_hudi(spark.createDataFrame(values, ["id", "revision"]), root, table,
                    key="id", ordering="revision")
    commits = timeline(uri)
    assert len(commits) == 2, commits
    # Start after the first completed write and before the second commit.
    start = commits[1].split("_")[0]
    snap = read_hudi_snapshot(spark, uri).select("id", "revision").collect()
    assert sorted(map(tuple, snap)) == [("a", 2), ("b", 1)]
    inc = (spark.read.format("hudi").option("hoodie.datasource.query.type", "incremental")
           .option("hoodie.datasource.read.begin.instanttime", start)
           .option("hoodie.enable.data.skipping", "false").load(uri).collect())
    print("probe", uri, commits, snap, inc, flush=True)
    assert [(r.id, r.revision, r._hoodie_commit_time) for r in inc] == [("a", 2, start)]
    if "--kafka" in sys.argv:
        root = "s3a://il14-kafka-test"
        schedules = read_hudi_snapshot(spark, root + "/silver/mbta_schedules_v1")
        assert schedules.count() == 1
        print("schedule count 1")
    for table, key in [("silver/vehicle_positions_v1", "event_id"),
                       ("silver/mbta_stop_delays_v1", "record_id"),
                       ("gold/route_hourly_v1", "metric_id")]:
        uri = root + "/" + table
        frame = read_hudi_snapshot(spark, uri)
        frame.createOrReplaceTempView("snapshot")
        checks = spark.sql(f"SELECT count(*), count(DISTINCT {key}) FROM snapshot").first()
        print(table, timeline(uri), checks)
        assert tuple(checks) == (1, 1)
        if "positions" in table:
            offset = frame.select("kafka_offset").first()[0]
            print("position offset", offset)
            assert offset == 1
        elif "delays" in table:
            assert frame.select("delay_seconds").first()[0] == -639
        else:
            assert frame.select("predicted_mean_delay_seconds").first()[0] == -639
finally:
    spark.stop()
