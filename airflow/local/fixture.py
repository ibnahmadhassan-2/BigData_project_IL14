"""Exercise C's real streaming callbacks on bounded local JSON files without a broker."""
import json
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import functions as F
from spark import stream
from spark.storage import session, storage_root
from targets import check_storage
import os


def kafka_interruption():
    """Single lab fault at the real Kafka microbatch barrier. Keep the first upsert."""
    check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
    if os.environ["IL14_BUCKET"] != "il14-kafka-test" or os.environ["IL14_STREAM_MODE"] != "available-now":
        raise RuntimeError("The failure probe requires the isolated bounded stream")
    start = stream.start_query

    def interrupted(batch, **options):
        process = options["process_batch"]

        def write_then_interrupt(rows, epoch):
            process(rows, epoch)
            if epoch == 0:
                try:
                    Path("/run/il14/kafka-interrupt.once").touch(exist_ok=False)
                except FileExistsError:
                    return
                raise RuntimeError("IL14_KAFKA_AFTER_UPSERT_BEFORE_CHECKPOINT")
        options["process_batch"] = write_then_interrupt
        return start(batch, **options)

    spark = session("IL14 Kafka replay test", storage_root(None))
    spark.sparkContext.setLogLevel("ERROR")
    try:
        with patch.object(stream, "start_query", interrupted):
            stream.start_stream(spark, source="positions", trigger="available-now",
                                root=storage_root(None)).awaitTermination()
    finally:
        spark.stop()


def run(source):
    check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
    if source not in ("positions", "mbta"):
        raise ValueError("Unsupported file fixture")
    root = storage_root(None)
    spark = session("IL14 isolated " + source, root)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        def records(spark, bootstrap, topic):
            frame = (spark.readStream.schema("topic STRING, offset LONG, key STRING, value STRING")
                     .option("maxFilesPerTrigger", 1).json(root + "/fixtures/" + source))
            return frame.select(F.encode("key", "UTF-8").alias("key"), F.encode("value", "UTF-8").alias("value"),
                                F.col("topic").alias("kafka_topic"), F.lit(0).alias("kafka_partition"),
                                F.col("offset").alias("kafka_offset"),
                                F.lit("2026-11-21T18:00:00Z").cast("timestamp").alias("kafka_timestamp"))

        start = stream.start_query

        def checkpointed(batch, **options):
            options["checkpoint"] = options["checkpoint"].replace("/checkpoints/", "/checkpoints/fixture/")
            process = options["process_batch"]

            def process_once(rows, epoch):
                process(rows, epoch)
                # Simulate loss of the JVM after upsert and before Spark commits batch 1.
                if source == "positions" and epoch == 1:
                    marker = Path("/run/il14/interrupt.once")
                    try:
                        marker.touch(exist_ok=False)
                    except FileExistsError:
                        return
                    raise RuntimeError("IL14_TEST_AFTER_UPSERT_BEFORE_CHECKPOINT")

            options["process_batch"] = process_once
            return start(batch, **options)

        with patch.object(stream, "kafka_records", records), patch.object(stream, "start_query", checkpointed):
            query = stream.start_stream(spark, source=source, trigger="available-now", root=root)
            query.awaitTermination()
    finally:
        spark.stop()
