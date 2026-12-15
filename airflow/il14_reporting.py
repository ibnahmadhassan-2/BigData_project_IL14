"""IL14 checks and reporting in the local Spark runtime."""
import json
import math
import os
from contextlib import closing

if os.environ.get("IL14_ENVIRONMENT") == "lab":
    from targets import check_serving
else:
    from scripts.common.historical_targets import check_serving


def result(value):
    print("IL14_RESULT=" + json.dumps(value, sort_keys=True, allow_nan=False), flush=True)


def report(day, route, hours, coverage):
    if not hours or len({row["hour_start"] for row in hours}) != len(hours):
        raise ValueError("Missing or duplicate observed hours")
    visits = sum(row["matched_visit_count"] for row in hours)
    if visits <= 0 or visits != coverage["matched_visit_count"]:
        raise ValueError("Gold visit totals disagree with GTFS coverage")
    for row in hours:
        if (row["early_visit_count"] + row["on_time_visit_count"] + row["late_visit_count"]
                != row["matched_visit_count"] or not math.isfinite(row["mean_delay_seconds"])):
            raise ValueError("Inconsistent hourly metrics")
    candidates = coverage["candidate_visit_count"]
    if candidates < visits:
        raise ValueError("Invalid GTFS coverage denominator")
    return {
        "service_date": day, "route_id": route, "timezone": "America/New_York",
        "matched_visits": visits, "candidate_visits": candidates,
        "coverage_pct": round(100 * visits / candidates, 4),
        "mean_delay_seconds": round(math.fsum(
            r["matched_visit_count"] * r["mean_delay_seconds"] for r in hours
        ) / visits, 4),
        "on_time_pct": round(100 * sum(r["on_time_visit_count"] for r in hours) / visits, 4),
        "hours_utc": [
            {**{k: row[k] for k in ("matched_visit_count", "early_visit_count", "on_time_visit_count",
                                     "late_visit_count", "mean_delay_seconds", "p90_delay_seconds",
                                     "early_tolerance_seconds", "late_tolerance_seconds")},
             "hour": row["hour_start"].isoformat() + "Z"}
            for row in sorted(hours, key=lambda r: r["hour_start"])
        ],
    }


def observed(spark, root, day, route):
    from grafana.refresh_serving import _tag_observed_dataset, _validate_frame
    from grafana.serving import SOURCE_PATHS
    from pyspark.sql import functions as F
    from spark.storage import read_hudi_snapshot

    rows = {}
    for name in ("il14_observed_route_hourly", "il14_observed_coverage"):
        frame = read_hudi_snapshot(spark, root + "/" + SOURCE_PATHS[name])
        frame = frame.where((F.col("service_date") == day) & (F.col("route_id") == route))
        rows[name] = _validate_frame(_tag_observed_dataset(frame), name).collect()
    coverage, = rows["il14_observed_coverage"]
    summary = report(day, route, rows["il14_observed_route_hourly"], coverage)
    return rows, summary


def check_metrics(meta, dataset, version):
    if (not meta or meta["status"] != "complete" or meta["dataset_id"] != dataset
            or meta["model_version"] != version or min(meta["holdout_rows"], meta["train_rows"]) < 1
            or max(meta["train_dates"]) >= min(meta["holdout_dates"])
            or len(set(meta["train_dates"] + meta["holdout_dates"])) < 5):
        raise ValueError("Invalid ML artifact or chronological split")
    metrics = meta["metrics"]
    for name in ("model_mae_seconds", "zero_delay_baseline_mae_seconds"):
        if not math.isfinite(metrics[name]) or metrics[name] < 0:
            raise ValueError("Invalid MAE")
    return {**metrics, "improvement_seconds": metrics["zero_delay_baseline_mae_seconds"]
            - metrics["model_mae_seconds"]}


def publish_model_only(spark, root, version):
    """Publish the two ML relations transactionally when there is no live feed yet."""
    import psycopg2
    from psycopg2.extras import execute_values
    from grafana.refresh_serving import _filter_prediction_version, _model_evaluation_rows, _validate_frame
    from grafana.serving import TABLE_SPECS, SOURCE_PATHS
    from spark.position_serving import parse_db_credentials
    from spark.storage import read_hudi_snapshot

    name = "il14_delay_predictions"
    predictions = read_hudi_snapshot(spark, root + "/" + SOURCE_PATHS[name])
    predictions = _validate_frame(_filter_prediction_version(predictions, version), name).persist()
    try:
        expected = predictions.count()
        if not expected:
            raise ValueError("No Gold predictions for the requested model")
        evaluations = _model_evaluation_rows(spark, root, predictions)
        with closing(psycopg2.connect(**parse_db_credentials())) as db, db, db.cursor() as cur:
            cur.execute("SET LOCAL TIME ZONE 'UTC'")
            for table, frame in [(name, predictions), ("il14_model_evaluation", evaluations)]:
                spec = TABLE_SPECS[table]
                cur.execute(spec["ddl"])
                cols = spec["columns"]
                # Replace only this version. Preserve other historical experiments.
                cur.execute(f"DELETE FROM public.{table} WHERE model_version=%s", (version,))
                execute_values(cur, f"INSERT INTO public.{table} ({','.join(cols)}) VALUES %s",
                               (tuple(row) for row in frame.select(*cols).toLocalIterator()),
                               page_size=500)
                cur.execute(f"SELECT count(*) FROM public.{table} WHERE model_version=%s", (version,))
                if cur.fetchone()[0] != expected:
                    raise ValueError(f"Serving count mismatch for {table}")
    finally:
        predictions.unpersist()


def publish_lab_live(spark, root):
    """The split Kafka bucket has no authoritative ML or historical snapshots."""
    import psycopg2
    from psycopg2.extras import execute_values
    from pyspark.sql import Window, functions as F
    from grafana.refresh_serving import _validate_frame
    from grafana.serving import POSITIONS_RELATION, SOURCE_PATHS, TABLE_SPECS
    from spark.position_serving import parse_db_credentials
    from spark.storage import exists, read_hudi_snapshot

    counts = {}
    with closing(psycopg2.connect(**parse_db_credentials())) as db, db, db.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        for name in ("il14_route_hourly", POSITIONS_RELATION):
            path = root + "/" + SOURCE_PATHS[name]
            if name == POSITIONS_RELATION and not exists(spark, path):
                continue
            frame = _validate_frame(read_hudi_snapshot(spark, path), name)
            if name == POSITIONS_RELATION:
                latest = Window.partitionBy("vehicle_id").orderBy(
                    F.desc("vehicle_timestamp"), F.desc("event_id"))
                frame = frame.withColumn("_latest", F.row_number().over(latest)).where("_latest = 1")
            spec = TABLE_SPECS[name]
            cols = spec["columns"]
            rows = frame.select(*cols).persist()
            try:
                counts[name] = rows.count()
                if not counts[name]:
                    raise ValueError(f"Refusing to clear {name} on empty input")
                cur.execute(spec["ddl"])
                cur.execute(f"DELETE FROM public.{name}")
                execute_values(cur, f"INSERT INTO public.{name} ({','.join(cols)}) VALUES %s",
                               (tuple(row) for row in rows.toLocalIterator()), page_size=500)
                cur.execute(f"SELECT count(*) FROM public.{name}")
                if cur.fetchone()[0] != counts[name]:
                    raise ValueError(f"Serving count mismatch for {name}")
            finally:
                rows.unpersist()
    result(counts)


def refresh(spark, root, version="", scope=None):
    """Keep the old observed-only installation usable before the first live batch."""
    import psycopg2
    from psycopg2.extras import execute_values
    from grafana.serving import TABLE_SPECS
    from grafana.refresh_serving import refresh as team_refresh
    from spark.position_serving import parse_db_credentials
    from spark.storage import exists, GOLD_HOURLY, SILVER_POSITIONS
    from ml.common import validate_model_version

    check_serving()
    if os.getenv("IL14_ALLOW_OBSERVED_REFRESH") != "true":
        raise ValueError("Serving disabled")
    if scope:
        rows, summary = observed(spark, root, *scope)
    elif version and (os.getenv("IL14_ENVIRONMENT") == "lab"
                      or not exists(spark, root + "/" + GOLD_HOURLY)):
        # A lab can host multiple cohorts. Publish only this model's two relations.
        return publish_model_only(spark, root, validate_model_version(version))
    elif os.getenv("IL14_ENVIRONMENT") == "lab" and root == "s3a://il14-kafka-test":
        return publish_lab_live(spark, root)
    with closing(psycopg2.connect(**parse_db_credentials())) as db, db, db.cursor() as cur:
        cur.execute("SET LOCAL TIME ZONE 'UTC'")
        # Additive migration of the local historical table created before student D's update.
        cur.execute(TABLE_SPECS["il14_observed_route_hourly"]["ddl"])
        cur.execute("ALTER TABLE public.il14_observed_route_hourly ADD COLUMN IF NOT EXISTS "
                    "dataset_id TEXT NOT NULL DEFAULT 'mbta-observed'")
        if scope:
            for name, records in rows.items():
                spec = TABLE_SPECS[name]
                cur.execute(spec["ddl"])
                cur.execute(f"DELETE FROM public.{name} WHERE service_date=%s AND route_id=%s", scope)
                cols = spec["columns"]
                execute_values(cur, f"INSERT INTO public.{name} ({','.join(cols)}) VALUES %s",
                               [tuple(row[c] for c in cols) for row in records])
            result({"published_hours": len(summary["hours_utc"])})
            return
        if not version:
            cur.execute("SELECT to_regclass('public.il14_delay_predictions')")
            if cur.fetchone()[0]:
                cur.execute("SELECT model_version FROM public.il14_delay_predictions "
                            "ORDER BY computed_at DESC, model_version DESC LIMIT 1")
                latest = cur.fetchone()
                if latest:
                    version = latest[0]
            version = version or os.getenv("IL14_MODEL_VERSION")
            if not version and exists(spark, root + "/gold/delay_predictions_v1"):
                raise ValueError("Configure IL14_MODEL_VERSION before first ML refresh")
    version = validate_model_version(version or "no-model-yet")
    if not exists(spark, root + "/" + GOLD_HOURLY):
        raise ValueError("Run il14_hourly before publishing the full dashboard")
    # D's refresh treats missing optional sources as empty tables. Never clear a
    # previously populated relation when its Hudi source or requested version vanishes.
    from grafana.serving import SOURCE_PATHS
    from spark.storage import read_hudi_snapshot
    with closing(psycopg2.connect(**parse_db_credentials())) as db, db, db.cursor() as cur:
        for name, path in SOURCE_PATHS.items():
            cur.execute("SELECT to_regclass(%s)", ("public." + name,))
            if not cur.fetchone()[0]:
                continue
            cur.execute(f"SELECT EXISTS (SELECT FROM public.{name})")
            if not cur.fetchone()[0]:
                continue
            frame = read_hudi_snapshot(spark, root + "/" + path)
            if name == "il14_delay_predictions":
                frame = frame.where(frame.model_version == version)
            if frame.isEmpty():
                raise ValueError(f"Refusing to clear {name} on empty input")
    url = os.environ["IL14_GRAFANA_DB_URL"]
    team_refresh(spark, root, url if url.startswith("jdbc:") else "jdbc:" + url,
                 os.environ["IL14_GRAFANA_DB_USER"], os.environ["IL14_GRAFANA_DB_PASSWORD"],
                 version, refresh_positions=exists(spark, root + "/" + SILVER_POSITIONS))
