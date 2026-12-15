"""Section 4 storage paths and Hudi writes."""

import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

hadoop_default = r"C:\Users\PC\.gemini\antigravity\scratch\hadoop"
if os.name == "nt" and "HADOOP_HOME" not in os.environ and os.path.exists(hadoop_default):
    os.environ["HADOOP_HOME"] = hadoop_default
    os.environ["PATH"] = os.path.join(hadoop_default, "bin") + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession, functions as F

SILVER_POSITIONS = "silver/vehicle_positions_v1"
SILVER_DELAYS = "silver/stop_delays_v1"
GOLD_HOURLY = "gold/route_hourly_v1"


def required_env(name):
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Set {name} before running this job")
    return value


def storage_root(local_root):
    if local_root is not None:
        p = Path(local_root).resolve()
        p.mkdir(parents=True, exist_ok=True)
        return str(p).replace("\\", "/")
    return f"s3a://{os.environ.get('IL14_BUCKET', 'il14')}"


def session(name, root, *, master="local[1]", scheduler_mode="FIFO", driver_host="127.0.0.1",
            driver_bind_address="127.0.0.1", standalone_cores=2):
    # Airflow batch jobs use the same session helper. In production, opt into
    # the Spark standalone HA cluster through the runtime environment.
    if master == "local[1]":
        master = os.environ.get("IL14_SPARK_MASTER", "").strip() or master
    if master.startswith("spark://"):
        driver_host = os.environ.get("IL14_SPARK_DRIVER_HOST", driver_host)
        driver_bind_address = os.environ.get(
            "IL14_SPARK_DRIVER_BIND_ADDRESS", driver_bind_address
        )

    python_exe = sys.executable.replace("\\", "/")
    hadoop_dir = hadoop_default.replace("\\", "/")
    builder = (
        SparkSession.builder.appName(name)
        .master(master)
        .config("spark.scheduler.mode", scheduler_mode)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", driver_host)
        .config("spark.driver.bindAddress", driver_bind_address)
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .config("spark.driver.extraJavaOptions", f"-Dhadoop.home.dir={hadoop_dir}")
        .config("spark.hadoop.io.native.lib.available", "false")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )
    if master.startswith("spark://"):
        driver_port = int(os.environ.get("IL14_SPARK_DRIVER_PORT", "17079"))
        driver_block_manager_port = int(
            os.environ.get("IL14_SPARK_DRIVER_BLOCK_MANAGER_PORT", "17080")
        )
        # Executors from separate applications can share a Worker host. Give
        # each executor an ephemeral BlockManager port to avoid port conflicts.
        block_manager_port = int(os.environ.get("IL14_SPARK_BLOCK_MANAGER_PORT", "0"))
        ui_port = int(os.environ.get("IL14_SPARK_UI_PORT", "18082"))
        cores_max = int(os.environ.get("IL14_SPARK_CORES_MAX", str(standalone_cores)))
        for env_name, port in (
            ("IL14_SPARK_DRIVER_PORT", driver_port),
            ("IL14_SPARK_DRIVER_BLOCK_MANAGER_PORT", driver_block_manager_port),
            ("IL14_SPARK_BLOCK_MANAGER_PORT", block_manager_port),
            ("IL14_SPARK_UI_PORT", ui_port),
        ):
            minimum = 0 if env_name == "IL14_SPARK_BLOCK_MANAGER_PORT" else 1
            if not minimum <= port <= 65535:
                raise ValueError(f"{env_name} must be between {minimum} and 65535")
        if cores_max < 1:
            raise ValueError("IL14_SPARK_CORES_MAX must be positive")
        builder = (
            builder.config("spark.driver.port", str(driver_port))
            .config("spark.driver.blockManager.port", str(driver_block_manager_port))
            .config("spark.blockManager.port", str(block_manager_port))
            .config("spark.ui.enabled", "true")
            .config("spark.ui.port", str(ui_port))
            .config("spark.port.maxRetries", "0")
            .config("spark.cores.max", str(cores_max))
            .config("spark.executor.cores", "1")
            .config("spark.executor.memory", "1g")
        )
    if root.startswith("s3a://"):
        endpoint = urlsplit(required_env("IL14_S3_ENDPOINT"))
        if endpoint.scheme not in ("http", "https") or not endpoint.netloc:
            raise ValueError("IL14_S3_ENDPOINT must be an HTTP(S) URL with a host")
        builder = (
            builder.config("spark.hadoop.fs.s3a.endpoint", endpoint.geturl())
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(endpoint.scheme == "https").lower())
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "com.amazonaws.auth.EnvironmentVariableCredentialsProvider")
        )
    return builder.getOrCreate()


def hadoop_path(spark, uri):
    context = spark.sparkContext
    path = context._jvm.org.apache.hadoop.fs.Path(uri)
    return path.getFileSystem(context._jsc.hadoopConfiguration()), path


def exists(spark, uri):
    fs, path = hadoop_path(spark, uri)
    return fs.exists(path)


def read_hudi_snapshot(spark, uri):
    # Hudi 1.1.1's column-statistics lookup can wait on Spark's cache lock
    # while a broadcast join is materializing a cached snapshot.
    return spark.read.format("hudi").option("hoodie.enable.data.skipping", "false").load(uri)


def write_hudi(rows, root, table, *, key, ordering, operation):
    rows = rows.persist()
    try:
        if rows.isEmpty():
            return False
        options = {
            "hoodie.table.name": table.rsplit("/", 1)[-1],
            "hoodie.datasource.write.table.type": "COPY_ON_WRITE",
            "hoodie.datasource.write.operation": operation,
            "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
            "hoodie.datasource.write.recordkey.field": key,
            "hoodie.table.ordering.fields": ordering,
            "hoodie.write.record.merge.mode": "EVENT_TIME_ORDERING",
        }
        if rows.sparkSession.sparkContext.master.startswith("spark://"):
            # Remote executors can write markers to MinIO. The embedded
            # timeline server otherwise uses a port outside the driver's mappings.
            options.update({"hoodie.embed.timeline.server": "false", "hoodie.write.markers.type": "DIRECT"})
        (rows.write.format("hudi").options(**options).mode("append").save(f"{root}/{table}"))
        return True
    finally:
        rows.unpersist()


def upsert_hudi(rows, root, table, *, key, ordering):
    """Merge by logical key and keep the winner by offset or computation time."""
    return write_hudi(rows, root, table, key=key, ordering=ordering, operation="upsert")


def replace_hudi_scope(rows, root, table, *, key, scope, computed_at):
    """Refresh a complete slice and remove keys that disappeared from that slice."""
    updated = upsert_hudi(rows, root, table, key=key, ordering="computed_at")
    path = f"{root}/{table}"
    if not exists(rows.sparkSession, path):
        return updated
    obsolete = (
        read_hudi_snapshot(rows.sparkSession, path).where(scope)
        .join(rows.select(key), key, "left_anti")
        .select(*rows.columns)
        .withColumn("computed_at", F.lit(computed_at))
    )
    removed = write_hudi(obsolete, root, table, key=key, ordering="computed_at", operation="delete")
    return updated or removed


def write_quarantine(spark, rows, root):
    # This small side output uses a deterministic object name per Kafka offset.
    payload = F.to_json(
        F.struct(*rows.columns),
        {"ignoreNullFields": "false", "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX"},
    ).alias("payload")
    records = rows.select("kafka_topic", "kafka_partition", "kafka_offset", payload)
    written = 0
    for row in records.toLocalIterator():
        relative = f"quarantine/spark/{row.kafka_topic}/{row.kafka_partition}/{row.kafka_offset}.json"
        fs, path = hadoop_path(spark, f"{root}/{relative}")
        fs.mkdirs(path.getParent())
        output = fs.create(path, True)
        try:
            output.write(bytearray((row.payload + "\n").encode("utf-8")))
        finally:
            output.close()
        written += 1
    return written
