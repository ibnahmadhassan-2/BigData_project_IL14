import json
from pathlib import Path

import pytest

from grafana.serving import SOURCE_PATHS, TABLE_SPECS, refresh_transaction, source_paths


def test_serving_relations_match_shared_schema_columns():
    root = Path(__file__).resolve().parents[2]
    contracts = {
        "il14_latest_vehicle_positions": "silver_vehicle_position.schema.json",
        "il14_route_hourly": "gold_route_hour.schema.json",
        "il14_delay_predictions": "gold_delay_prediction.schema.json",
    }
    for relation, schema_name in contracts.items():
        schema = json.loads(
            (root / "contracts" / "team" / "schemas" / schema_name).read_text(encoding="utf-8")
        )
        assert TABLE_SPECS[relation]["columns"] == tuple(schema["properties"])
    assert SOURCE_PATHS == {
        "il14_latest_vehicle_positions": "silver/vehicle_positions_v1",
        "il14_route_hourly": "gold/route_hourly_v1",
        "il14_observed_route_hourly": "gold/mbta_observed_route_hourly_v1",
        "il14_observed_coverage": "gold/mbta_observed_coverage_v1",
        "il14_delay_predictions": "gold/delay_predictions_v1",
        "il14_stop_delays": "silver/stop_delays_v1",
    }
    assert TABLE_SPECS["il14_stop_delays"]["columns"] == (
        "event_id", "dataset_id", "kind", "route_id", "stop_key", "service_date",
        "event_time", "arrival_at", "scheduled_arrival_at", "delay_seconds",
    )
    assert TABLE_SPECS["il14_observed_route_hourly"]["columns"] == (
        "metric_id", "dataset_id", "service_date", "route_id", "hour_start",
        "matched_visit_count", "early_visit_count", "on_time_visit_count",
        "late_visit_count", "early_pct", "on_time_pct", "late_pct",
        "mean_delay_seconds", "median_delay_seconds", "p90_delay_seconds",
        "max_delay_seconds", "early_tolerance_seconds", "late_tolerance_seconds",
        "computed_at",
    )
    assert TABLE_SPECS["il14_observed_coverage"]["columns"] == (
        "coverage_id", "dataset_id", "service_date", "route_id",
        "input_arrival_record_count", "missing_actual_arrival_count",
        "missing_gtfs_identity_count", "candidate_arrival_record_count",
        "candidate_visit_count", "matched_visit_count", "unmatched_schedule_count",
        "conflicting_actual_arrival_count", "conflicting_schedule_count", "computed_at",
    )


def test_missing_prediction_hudi_path_is_optional_but_other_sources_are_required():
    present = {
        "s3a://il14/silver/vehicle_positions_v1",
        "s3a://il14/gold/route_hourly_v1",
    }
    paths = source_paths("s3a://il14/", lambda uri: uri in present)
    assert paths == {
        "il14_latest_vehicle_positions": "s3a://il14/silver/vehicle_positions_v1",
        "il14_route_hourly": "s3a://il14/gold/route_hourly_v1",
        "il14_observed_route_hourly": None,
        "il14_observed_coverage": None,
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
    }
    with pytest.raises(FileNotFoundError, match="Required Hudi source"):
        source_paths("s3a://il14", lambda uri: uri.endswith("route_hourly_v1"))


def test_invalid_existing_hudi_schema_is_rejected():
    pytest.importorskip("pyspark")
    from grafana.refresh_serving import _validate_frame

    class InvalidFrame:
        columns = []

    with pytest.raises(ValueError, match="missing contractual fields"):
        _validate_frame(InvalidFrame(), "il14_delay_predictions")


def test_invalid_existing_stop_delay_rows_are_not_silently_filtered(local_spark):
    from datetime import datetime
    from grafana.refresh_serving import _stop_delay_schema, _validate_frame

    source = local_spark.createDataFrame([(
        "a" * 64, "sim:fixture", "unknown", "trip", "66", "stop", 1,
        "2026-11-20", "b" * 64, datetime(2026, 11, 20, 12),
        "stop_events_v1", 0, 10, datetime(2026, 11, 20, 12),
        "c" * 64, datetime(2026, 11, 20, 12), datetime(2026, 11, 20, 12),
        datetime(2026, 11, 20, 11, 59), 60,
    )], _stop_delay_schema())
    with pytest.raises(ValueError, match="contract-invalid"):
        _validate_frame(source, "il14_stop_delays")


class FakeStatement:
    def __init__(self, fail_on=None):
        self.statements = []
        self.fail_on = fail_on

    def executeUpdate(self, sql):
        self.statements.append(sql)
        if self.fail_on == len(self.statements):
            raise RuntimeError("simulated SQL failure")

    def close(self):
        pass


class FakeConnection:
    def __init__(self, fail_on=None):
        self.statement = FakeStatement(fail_on)
        self.autocommit = True
        self.autocommit_changes = []
        self.commits = 0
        self.rollbacks = 0

    def createStatement(self):
        return self.statement

    def setAutoCommit(self, value):
        self.autocommit = value
        self.autocommit_changes.append(value)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


def test_refresh_creates_prediction_contract_and_replaces_all_relations_once():
    connection = FakeConnection()
    stages = {
        "il14_latest_vehicle_positions": "il14_stage_0123456789ab_positions",
        "il14_route_hourly": "il14_stage_0123456789ab_route_hours",
        "il14_observed_route_hourly": None,
        "il14_observed_coverage": None,
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
        "il14_model_evaluation": None,
    }
    refresh_transaction(connection, stages)
    sql = connection.statement.statements
    assert connection.commits == 1
    assert connection.rollbacks == 0
    assert connection.autocommit_changes == [False, True]
    assert len([item for item in sql if item.startswith("DELETE FROM")]) == 7
    assert any("CREATE TABLE IF NOT EXISTS public.il14_delay_predictions" in item for item in sql)
    assert any("CREATE TABLE IF NOT EXISTS public.il14_observed_coverage" in item for item in sql)
    assert any("vehicle_timestamp\" AT TIME ZONE 'UTC'" in item for item in sql)
    assert not any("INSERT INTO public.\"il14_delay_predictions\"" in item for item in sql)
    assert any("DROP TABLE public.\"il14_stage_0123456789ab_positions\"" in item for item in sql)
    assert "predicted_delay_seconds DOUBLE PRECISION NOT NULL" in TABLE_SPECS["il14_delay_predictions"]["ddl"]


def test_prediction_stage_casts_service_date_and_utc_timestamps():
    from grafana.serving import _insert_sql

    sql = _insert_sql("il14_delay_predictions", "il14_stage_0123456789ab_delay_predictions")
    assert 'CAST("service_date" AS DATE) AS "service_date"' in sql
    assert '"scheduled_arrival_at" AT TIME ZONE \'UTC\'' in sql


def test_observed_staging_casts_service_date_and_utc_timestamps():
    from grafana.serving import _insert_sql

    hourly_sql = _insert_sql(
        "il14_observed_route_hourly",
        "il14_stage_0123456789ab_observed_route_hourly",
    )
    coverage_sql = _insert_sql(
        "il14_observed_coverage",
        "il14_stage_0123456789ab_observed_coverage",
    )
    assert 'CAST("service_date" AS DATE) AS "service_date"' in hourly_sql
    assert '"hour_start" AT TIME ZONE \'UTC\'' in hourly_sql
    assert 'CAST("service_date" AS DATE) AS "service_date"' in coverage_sql
    assert '"computed_at" AT TIME ZONE \'UTC\'' in coverage_sql


def test_observed_frames_are_tagged_and_validated(local_spark):
    from datetime import datetime
    from grafana.refresh_serving import (
        _observed_coverage_schema,
        _observed_route_hourly_schema,
        _tag_observed_dataset,
        _validate_frame,
    )
    from pyspark.sql import types as T

    route_schema = T.StructType([
        field for field in _observed_route_hourly_schema().fields
        if field.name != "dataset_id"
    ])
    route_rows = local_spark.createDataFrame([(
        "a" * 64, "2026-11-20", "66", datetime(2026, 11, 20, 15),
        3, 1, 1, 1, 33.333, 33.333, 33.334, 100.0, 60.0, 150.0, 200,
        60, 300, datetime(2026, 11, 20, 16),
    )], route_schema)
    tagged_route = _validate_frame(
        _tag_observed_dataset(route_rows), "il14_observed_route_hourly"
    ).first()
    assert tagged_route.dataset_id == "mbta-observed"
    assert tagged_route.service_date == "2026-11-20"
    assert tagged_route.matched_visit_count == 3

    coverage_schema = T.StructType([
        field for field in _observed_coverage_schema().fields
        if field.name != "dataset_id"
    ])
    coverage_rows = local_spark.createDataFrame([(
        "b" * 64, "2026-11-20", "66",
        5, 1, 0, 4, 3, 2, 1, 0, 0, datetime(2026, 11, 20, 16),
    )], coverage_schema)
    tagged_coverage = _validate_frame(
        _tag_observed_dataset(coverage_rows), "il14_observed_coverage"
    ).first()
    assert tagged_coverage.dataset_id == "mbta-observed"
    assert tagged_coverage.candidate_visit_count == 3


def test_observed_hourly_count_inconsistency_is_rejected(local_spark):
    from datetime import datetime
    from grafana.refresh_serving import (
        _observed_route_hourly_schema,
        _tag_observed_dataset,
        _validate_frame,
    )
    from pyspark.sql import functions as F
    from pyspark.sql import types as T

    schema = T.StructType([
        field for field in _observed_route_hourly_schema().fields
        if field.name != "dataset_id"
    ])
    rows = local_spark.createDataFrame([(
        "a" * 64, "2026-11-20", "66", datetime(2026, 11, 20, 15),
        3, 1, 1, 1, 33.333, 33.333, 33.334, 100.0, 60.0, 150.0, 200,
        60, 300, datetime(2026, 11, 20, 16),
    )], schema)
    invalid = _tag_observed_dataset(rows).withColumn(
        "late_visit_count", F.lit(2).cast("long")
    )
    with pytest.raises(ValueError, match="contract-invalid"):
        _validate_frame(invalid, "il14_observed_route_hourly")


def test_only_configured_prediction_version_is_served(local_spark):
    from grafana.refresh_serving import _filter_prediction_version

    version = "silver-observed-20261116-20-v2"
    rows = local_spark.createDataFrame([
        (version, "mbta-observed"),
        ("mbta-lamp-20261116-20-v1", "mbta-history:20261116-20261120"),
    ], ["model_version", "dataset_id"])
    filtered = _filter_prediction_version(rows, version).collect()
    assert [(row.model_version, row.dataset_id) for row in filtered] == [
        (version, "mbta-observed")
    ]


def test_refresh_requires_model_version_from_environment(monkeypatch):
    from grafana.refresh_serving import _required_env

    version = "silver-observed-20261116-20-v2"
    monkeypatch.setenv("IL14_MODEL_VERSION", version)
    assert _required_env("IL14_MODEL_VERSION") == version
    monkeypatch.delenv("IL14_MODEL_VERSION")
    with pytest.raises(ValueError, match="IL14_MODEL_VERSION"):
        _required_env("IL14_MODEL_VERSION")


def test_observed_holdout_without_kind_is_labeled_and_validated(local_spark):
    from datetime import date, datetime
    from grafana.refresh_serving import (
        _join_model_evaluation_rows,
        _tag_observed_evaluation_kind,
        _validate_frame,
    )
    from pyspark.sql import types as T

    holdout = local_spark.createDataFrame([(
        "mbta-observed", "a" * 64, "66", date(2026, 11, 20),
        datetime(2026, 11, 20, 15), 120.0,
    )], T.StructType([
        T.StructField("dataset_id", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("service_date", T.DateType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("delay_seconds", T.DoubleType()),
    ]))
    tagged = _tag_observed_evaluation_kind(holdout, "mbta-observed")
    predictions = local_spark.createDataFrame([(
        "b" * 64, "silver-observed-20261116-20-v2", "mbta-observed", "a" * 64, 90.0,
    )], T.StructType([
        T.StructField("prediction_id", T.StringType()),
        T.StructField("model_version", T.StringType()),
        T.StructField("dataset_id", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("predicted_delay_seconds", T.DoubleType()),
    ]))
    evaluation = _join_model_evaluation_rows(
        tagged, predictions, "silver-observed-20261116-20-v2", 1
    )
    assert evaluation.first().kind == "observed"
    assert _validate_frame(evaluation, "il14_model_evaluation").count() == 1


def test_dashboard_uses_weighted_metrics_local_time_and_fixed_model_version():
    root = Path(__file__).resolve().parents[2]
    dashboard = json.loads(
        (root / "grafana" / "dashboards" / "il14.json").read_text(encoding="utf-8")
    )
    panels = {panel["id"]: panel for panel in dashboard["panels"]}
    assert dashboard["timezone"] == "America/New_York"
    assert panels[8]["type"] == "table"
    assert panels[9]["type"] == "table"

    def sql(panel_id):
        return " ".join(
            target["rawSql"] for target in panels[panel_id]["targets"]
        )

    assert "predicted_stop_count" in sql(2)
    assert "simulated_stop_count" in sql(2)
    weighted_sql = sql(8)
    assert (
        "SUM(mean_delay_seconds * matched_visit_count) / "
        "NULLIF(SUM(matched_visit_count), 0)"
    ) in weighted_sql
    assert "matched_visit_count" in weighted_sql
    assert "AVG(mean_delay_seconds)" not in weighted_sql
    assert "median_delay_seconds" not in weighted_sql
    on_time_sql = sql(9)
    assert "SUM(on_time_visit_count) * 100.0 / NULLIF(SUM(matched_visit_count), 0)" in on_time_sql
    assert "early_tolerance_seconds" in on_time_sql
    assert "late_tolerance_seconds" in on_time_sql
    assert "AVG(on_time_pct)" not in on_time_sql
    coverage_sql = sql(10)
    assert "matched_visit_count::double precision / NULLIF(candidate_visit_count, 0)" in coverage_sql
    assert "America/New_York" in coverage_sql
    expected_version = "silver-observed-20261116-20-v2"
    assert f"model_version = '{expected_version}'" in sql(4)
    assert f"model_version = '{expected_version}'" in sql(6)


def test_model_evaluation_serves_observed_holdout_alongside_model_score(local_spark):
    from grafana.refresh_serving import _join_model_evaluation_rows
    from grafana.refresh_serving import _validate_frame
    from pyspark.sql import functions as F
    from pyspark.sql import types as T
    from datetime import date, datetime

    holdout = local_spark.createDataFrame([(
        "mbta-history:20261116-20261120", "observed", "a" * 64, "66",
        date(2026, 11, 20), datetime(2026, 11, 21, 6), 120.0,
    )], T.StructType([
        T.StructField("dataset_id", T.StringType()),
        T.StructField("kind", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("route_id", T.StringType()),
        T.StructField("service_date", T.DateType()),
        T.StructField("scheduled_arrival_at", T.TimestampType()),
        T.StructField("delay_seconds", T.DoubleType()),
    ]))
    predictions = local_spark.createDataFrame([(
        "b" * 64, "rf-v1", "mbta-history:20261116-20261120", "a" * 64, 90.0,
    )], T.StructType([
        T.StructField("prediction_id", T.StringType()),
        T.StructField("model_version", T.StringType()),
        T.StructField("dataset_id", T.StringType()),
        T.StructField("stop_key", T.StringType()),
        T.StructField("predicted_delay_seconds", T.DoubleType()),
    ]))

    evaluation = _join_model_evaluation_rows(holdout, predictions, "rf-v1", 1)
    rows = evaluation.collect()
    assert len(rows) == 1
    assert rows[0].kind == "observed"
    assert rows[0].actual_delay_seconds == 120.0
    assert rows[0].predicted_delay_seconds == 90.0
    assert _validate_frame(evaluation, "il14_model_evaluation").count() == 1
    with pytest.raises(ValueError, match="contract-invalid"):
        _validate_frame(
            evaluation.withColumn("actual_delay_seconds", F.lit(float("nan"))),
            "il14_model_evaluation",
        )


@pytest.fixture(scope="module")
def local_spark():
    pytest.importorskip("pyspark")
    import os
    import sys
    from pyspark.sql import SparkSession

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("il14-grafana-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_refresh_rolls_back_if_any_relation_insert_fails():
    connection = FakeConnection(fail_on=9)
    stages = {
        "il14_latest_vehicle_positions": "il14_stage_0123456789ab_positions",
        "il14_route_hourly": None,
        "il14_observed_route_hourly": None,
        "il14_observed_coverage": None,
        "il14_delay_predictions": None,
        "il14_stop_delays": None,
        "il14_model_evaluation": None,
    }
    with pytest.raises(RuntimeError, match="simulated SQL failure"):
        refresh_transaction(connection, stages)
    assert connection.commits == 0
    assert connection.rollbacks == 1


def test_vps_reporting_refresh_skips_live_position_source_and_table():
    from grafana.serving import POSITIONS_RELATION

    def exists(uri):
        assert not uri.endswith("/silver/vehicle_positions_v1")
        return uri.endswith("/gold/route_hourly_v1")

    paths = source_paths("s3a://il14", exists, refresh_positions=False)
    assert POSITIONS_RELATION not in paths

    connection = FakeConnection()
    stages = {name: None for name in TABLE_SPECS if name != POSITIONS_RELATION}
    refresh_transaction(connection, stages, refresh_positions=False)
    assert connection.commits == 1
    assert all(POSITIONS_RELATION not in sql for sql in connection.statement.statements)
    assert any(
        'DELETE FROM public."il14_observed_route_hourly"' == sql
        for sql in connection.statement.statements
    )
