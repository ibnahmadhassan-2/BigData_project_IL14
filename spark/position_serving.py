"""Publish the latest accepted GPS position for each vehicle to PostgreSQL."""

import os
from datetime import datetime, timedelta, timezone
from urllib.parse import unquote, urlsplit

from pyspark.sql import Window, functions as F

POSITION_COLUMNS = (
    "vehicle_id", "event_id", "source", "route_id", "trip_id",
    "latitude", "longitude", "vehicle_timestamp", "ingested_at",
    "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
)
TIMESTAMP_COLUMNS = {"vehicle_timestamp", "ingested_at", "kafka_timestamp"}
ROUTE_ID_INDEX = POSITION_COLUMNS.index("route_id")


def parse_db_credentials():
    """Use the serving database connection parameters shared by both jobs."""
    url = os.environ.get("IL14_GRAFANA_DB_URL", "postgresql://postgres:postgres@localhost:5432/il14")
    parsed = urlsplit(url.removeprefix("jdbc:"))
    return {
        "dbname": unquote(parsed.path.lstrip("/")) or "il14",
        "user": os.environ.get("IL14_GRAFANA_DB_USER") or unquote(parsed.username or "postgres"),
        "password": os.environ.get("IL14_GRAFANA_DB_PASSWORD") or unquote(parsed.password or "postgres"),
        "host": parsed.hostname or "localhost",
        "port": parsed.port or 5432,
    }


def latest_position_rows(positions, *, include_kafka_timestamp_type=False):
    """Return one row per vehicle with unambiguous UTC DB timestamp values."""
    latest_first = Window.partitionBy("vehicle_id").orderBy(
        F.desc("vehicle_timestamp"), F.desc("event_id")
    )
    columns = [
        F.unix_micros(name).alias(name) if name in TIMESTAMP_COLUMNS else F.col(name)
        for name in POSITION_COLUMNS
    ]
    names = POSITION_COLUMNS
    if include_kafka_timestamp_type:
        names = (*names, "kafka_timestamp_type")
        timestamp_type = F.col("kafka_timestamp_type") if "kafka_timestamp_type" in positions.columns else F.lit(None)
        columns.append(timestamp_type.alias("kafka_timestamp_type"))
    rows = (
        positions.withColumn("_rank", F.row_number().over(latest_first))
        .where(F.col("_rank") == 1)
        .select(*columns)
        .collect()
    )
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    return [
        tuple(epoch + timedelta(microseconds=row[name]) if name in TIMESTAMP_COLUMNS else row[name]
              for name in names)
        for row in rows
    ]


def publish_latest_positions(positions, db_config, *, monitor=None):
    """Commit a batch of positions without rolling back newer vehicles on a retry."""
    import psycopg2
    from psycopg2.extras import execute_values

    rows = latest_position_rows(positions, include_kafka_timestamp_type=monitor is not None)
    if not rows:
        return 0
    timestamp_types = {}
    if monitor is not None:
        timestamp_types = {row[0]: row[-1] for row in rows}
        rows = [row[:-1] for row in rows]

    columns = ", ".join(POSITION_COLUMNS)
    updated = ", ".join(f"{name} = EXCLUDED.{name}" for name in POSITION_COLUMNS if name != "vehicle_id")
    query = f"""
        INSERT INTO il14_latest_vehicle_positions AS current_position ({columns}) VALUES %s
        ON CONFLICT (vehicle_id) DO UPDATE SET {updated}
        WHERE (EXCLUDED.vehicle_timestamp, EXCLUDED.event_id)
            > (current_position.vehicle_timestamp, current_position.event_id)
    """
    reached_sink = datetime.now(timezone.utc)
    try:
        conn = psycopg2.connect(**db_config, connect_timeout=5, options="-c statement_timeout=5000")
        try:
            with conn, conn.cursor() as cursor:
                if monitor is None:
                    execute_values(cursor, query, rows, page_size=500)
                else:
                    accepted = execute_values(
                        cursor, query + " RETURNING vehicle_id, route_id, kafka_timestamp", rows, page_size=500, fetch=True,
                    )
            available = datetime.now(timezone.utc)
        finally:
            conn.close()
    except psycopg2.Error:
        if monitor is not None:
            monitor.postgres_failed(sorted({row[ROUTE_ID_INDEX] for row in rows}))
        raise
    if monitor is not None and accepted:
        monitor.postgres_published(accepted, timestamp_types, reached_sink, available)
    return len(rows)
