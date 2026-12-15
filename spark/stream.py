"""Run checkpointed Kafka queries for Hudi history and optional live serving."""

import argparse
import os
import signal
import sys
from contextlib import contextmanager
from pathlib import Path
from time import perf_counter

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import functions as F

from spark.mbta_live import stage_batch
from spark.position_serving import parse_db_credentials, publish_latest_positions
from spark.processing import process_positions, process_stops, read_gtfs
from spark.storage import (
    SILVER_DELAYS, SILVER_POSITIONS, required_env, session, storage_root, upsert_hudi, write_quarantine,
)

SOURCES = {
    "positions": ("KAFKA_TOPIC", "positions_vehicules", SILVER_POSITIONS),
    "stops": ("KAFKA_STOP_TOPIC", "stop_events_v1", SILVER_DELAYS),
}
MBTA_CHECKPOINT = "silver/mbta_live_v1"
POSITIONS_SERVING_CHECKPOINT = "silver/vehicle_positions_postgres_v1"
POSITIONS_HISTORY_POOL = "positions-history"
POSITIONS_SERVING_POOL = "positions-serving"


def kafka_records(spark, bootstrap, topic, *, starting_offsets="earliest"):
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
        .select(
            "key", "value",
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("timestampType").alias("kafka_timestamp_type"),
        )
    )


@contextmanager
def scheduler_pool(spark, name):
    context = spark.sparkContext
    old_pool = context.getLocalProperty("spark.scheduler.pool")
    context.setLocalProperty("spark.scheduler.pool", name)
    try:
        yield
    finally:
        context.setLocalProperty("spark.scheduler.pool", old_pool)


def start_query(records, *, name, checkpoint, process_batch, trigger, interval):
    writer = (
        records.writeStream.queryName(name)
        .option("checkpointLocation", checkpoint)
        .foreachBatch(process_batch)
    )
    if trigger == "available-now":
        return writer.trigger(availableNow=True).start()
    return writer.trigger(processingTime=interval).start()


def start_stream(spark, *, source, trigger, root, monitoring=None):
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    if source == "mbta":
        predictions_topic = os.environ.get("KAFKA_PREDICTIONS_TOPIC", "predictions_arrets")
        schedules_topic = os.environ.get("KAFKA_SCHEDULES_TOPIC", "horaires_theoriques")
        if not predictions_topic or not schedules_topic or predictions_topic == schedules_topic:
            raise ValueError("Configure distinct Kafka topics for MBTA predictions and schedules")
        topic = f"{predictions_topic},{schedules_topic}"
        table = MBTA_CHECKPOINT
        gtfs = None
    else:
        variable, default, table = SOURCES[source]
        topic = os.environ.get(variable, default)
        gtfs = read_gtfs(spark, required_env("IL14_GTFS_URI")) if source == "stops" else None

    def write_history(batch, epoch):
        started = perf_counter()
        if source == "positions" and spark.sparkContext.master.startswith("spark://"):
            batch = batch.repartition(4, "kafka_offset")
        batch = batch.persist()
        try:
            if source == "mbta":
                stage_batch(spark, batch, root, predictions_topic=predictions_topic,
                            schedules_topic=schedules_topic)
            else:
                silver, rejected = process_stops(batch, gtfs) if gtfs else process_positions(batch)
                prepared = perf_counter()
                try:
                    committed = upsert_hudi(silver, root, table, key="event_id", ordering="kafka_offset")
                except Exception:
                    if monitoring is not None:
                        monitoring.record_event("il14_positions", "hudi_write_failed")
                    raise
                if committed and monitoring is not None:
                    monitoring.record_event("il14_positions", "hudi_commit")
                hudi_written = perf_counter()
                rejected_count = write_quarantine(spark, rejected, root)
                if source == "positions":
                    finished = perf_counter()
                    if monitoring is not None:
                        monitoring.record_history(epoch, rejected_count, committed,
                                                  round((hudi_written - prepared) * 1000))
                    print(
                        f"Position batch timings batch={epoch} "
                        f"prepare_ms={(prepared - started) * 1000:.0f} "
                        f"hudi_ms={(hudi_written - prepared) * 1000:.0f} "
                        f"quarantine_ms={(finished - hudi_written) * 1000:.0f} "
                        f"total_ms={(finished - started) * 1000:.0f}",
                        flush=True,
                    )
            print(f"Completed {source} batch {epoch}", flush=True)
        finally:
            batch.unpersist()

    pool = POSITIONS_HISTORY_POOL if source == "positions" else None

    def process_batch(batch, epoch):
        with scheduler_pool(spark, pool):
            write_history(batch, epoch)

    with scheduler_pool(spark, pool):
        return start_query(
            kafka_records(spark, bootstrap, topic), name=f"il14_{source}",
            checkpoint=f"{root}/checkpoints/{table}", process_batch=process_batch,
            trigger=trigger, interval="10 seconds",
        )


def start_positions_serving_stream(spark, *, trigger, root, monitoring=None):
    db_config = parse_db_credentials()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    variable, default, _ = SOURCES["positions"]
    topic = os.environ.get(variable, default)
    starting_offsets = "earliest" if trigger == "available-now" else "latest"

    def publish_batch(batch, epoch):
        started = perf_counter()
        with scheduler_pool(spark, POSITIONS_SERVING_POOL):
            silver, _ = process_positions(batch, include_kafka_timestamp_type=monitoring is not None)
            published = publish_latest_positions(silver, db_config, monitor=monitoring)

        print(f"Published {published} vehicle positions to PostgreSQL for batch {epoch}", flush=True)
        print(
            f"Position serving batch timings batch={epoch} vehicle_candidates={published} "
            f"total_ms={(perf_counter() - started) * 1000:.0f}",
            flush=True,
        )

    with scheduler_pool(spark, POSITIONS_SERVING_POOL):
        return start_query(
            kafka_records(spark, bootstrap, topic, starting_offsets=starting_offsets),
            name="il14_positions_postgres", checkpoint=f"{root}/checkpoints/{POSITIONS_SERVING_CHECKPOINT}",
            process_batch=publish_batch, trigger=trigger, interval="3 seconds",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", choices=(*SOURCES, "mbta"), required=True)
    parser.add_argument("--trigger", choices=("available-now", "continuous"), default="available-now")
    parser.add_argument("--local-root", type=Path, help="Use an isolated local Hudi and checkpoint directory")
    position_options = parser.add_mutually_exclusive_group()
    position_options.add_argument("--publish-positions", action="store_true",
                                  help="Run the existing combined positions application")
    position_options.add_argument("--positions-mode", choices=("history", "live", "both"),
                                  help="Choose the positions queries to run in this application")
    args = parser.parse_args()
    if (args.publish_positions or args.positions_mode) and args.source != "positions":
        parser.error("Positions query options require --source positions")
    mode = args.positions_mode or ("both" if args.publish_positions else "history")
    live = mode in ("live", "both")
    root = storage_root(args.local_root)
    spark_options = {"master": "local[2]", "scheduler_mode": "FAIR"} if mode == "both" else {}
    standalone = os.environ.get("IL14_SPARK_MASTER", "").strip()
    if standalone:
        if not standalone.startswith("spark://"):
            parser.error("IL14_SPARK_MASTER must be a spark:// Master URL")
        spark_options.update(
            master=standalone,
            standalone_cores=2,
            driver_host=required_env("IL14_SPARK_DRIVER_HOST"),
            driver_bind_address=os.environ.get("IL14_SPARK_DRIVER_BIND_ADDRESS", "0.0.0.0"),
        )
    application = ({
        "history": "IL14 Silver positions Hudi history",
        "live": "IL14 Live positions PostgreSQL",
        "both": "IL14 Silver positions",
    }[mode] if args.source == "positions" else f"IL14 Silver {args.source}")
    spark = session(application, root, **spark_options)
    spark.sparkContext.setLogLevel("WARN")
    if standalone:
        print(f"Position mode {mode} using {standalone}, Spark application {spark.sparkContext.applicationId}", flush=True)
    queries = []
    monitoring = None

    def stop_requested(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop_requested)
    try:
        if (args.publish_positions or args.positions_mode) and os.environ.get("IL14_PIPELINE_METRICS") == "true":
            from spark.monitoring import PipelineMonitor

            monitoring = PipelineMonitor(parse_db_credentials())
            spark.streams.addListener(monitoring)
        if mode != "live":
            queries.append(start_stream(spark, source=args.source, trigger=args.trigger, root=root,
                                        monitoring=monitoring))
        if live:
            queries.append(start_positions_serving_stream(spark, trigger=args.trigger, root=root,
                                                          monitoring=monitoring))
        if len(queries) > 1 and args.trigger == "continuous":
            spark.streams.awaitAnyTermination()
        else:
            for query in queries:
                query.awaitTermination()
    except KeyboardInterrupt:
        print(f"Stopping {args.source} stream", flush=True)
        if args.trigger == "available-now":
            raise SystemExit(130)
    finally:
        try:
            for query in reversed(queries):
                if query.isActive:
                    query.stop()
        finally:
            try:
                spark.stop()
            finally:
                if monitoring is not None:
                    monitoring.close()


if __name__ == "__main__":
    main()
