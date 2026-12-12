"""Unit tests for Student D's PostgreSQL serving refresh."""

import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

import pytest
from pyspark.sql import Row, SparkSession

from spark.position_serving import latest_position_rows, parse_db_credentials


def test_parse_db_credentials_jdbc():
    with patch.dict(os.environ, {"IL14_GRAFANA_DB_URL": "jdbc:postgresql://postgres:5432/il14"}):
        creds = parse_db_credentials()
        assert creds["host"] == "postgres"
        assert creds["port"] == 5432
        assert creds["dbname"] == "il14"


def test_parse_db_credentials_custom():
    with patch.dict(os.environ, {
        "IL14_GRAFANA_DB_URL": "postgresql://custom_user:custom_pass@myhost:5433/mydb"
    }):
        creds = parse_db_credentials()
        assert creds["host"] == "myhost"
        assert creds["port"] == 5433
        assert creds["dbname"] == "mydb"
        assert creds["user"] == "custom_user"
        assert creds["password"] == "custom_pass"


@pytest.fixture(scope="session")
def spark():
    python_exe = sys.executable.replace("\\", "/")
    session = (
        SparkSession.builder.master("local[1]")
        .appName("Serving Tests")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.pyspark.python", python_exe)
        .config("spark.pyspark.driver.python", python_exe)
        .getOrCreate()
    )
    yield session
    session.stop()


def test_live_position_writer_keeps_latest_per_vehicle(spark):
    # Two events for same vehicle, different timestamps
    rows = [
        Row(
            event_id="evt_old",
            source="MBTA",
            vehicle_id="bus_1",
            route_id="1",
            trip_id="trip_1",
            latitude=42.35,
            longitude=-71.06,
            vehicle_timestamp=datetime(2026, 11, 16, 12, 0, 0, tzinfo=timezone.utc),
            ingested_at=datetime(2026, 11, 16, 12, 0, 5, tzinfo=timezone.utc),
            kafka_topic="positions_vehicules",
            kafka_partition=0,
            kafka_offset=100,
            kafka_timestamp=datetime(2026, 11, 16, 12, 0, 2, tzinfo=timezone.utc),
        ),
        Row(
            event_id="evt_new",
            source="MBTA",
            vehicle_id="bus_1",
            route_id="1",
            trip_id="trip_1",
            latitude=42.36,
            longitude=-71.07,
            vehicle_timestamp=datetime(2026, 11, 16, 12, 5, 0, tzinfo=timezone.utc),
            ingested_at=datetime(2026, 11, 16, 12, 5, 5, tzinfo=timezone.utc),
            kafka_topic="positions_vehicules",
            kafka_partition=0,
            kafka_offset=101,
            kafka_timestamp=datetime(2026, 11, 16, 12, 5, 2, tzinfo=timezone.utc),
        ),
    ]
    pos_df = spark.createDataFrame(rows)
    latest = latest_position_rows(pos_df)
    assert len(latest) == 1
    assert latest[0][0] == "bus_1"
    assert latest[0][1] == "evt_new"
    assert latest[0][5] == 42.36
