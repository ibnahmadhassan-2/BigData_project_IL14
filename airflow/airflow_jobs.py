"""Bounded Airflow commands. Execute inside the IL14 Spark image only."""
import os
import re
import runpy
import sys
from datetime import date

from il14_reporting import check_metrics, observed, refresh, result
if os.environ.get("IL14_ENVIRONMENT") == "lab":
    from targets import check_storage
else:
    from scripts.common.historical_targets import check_storage
from spark.storage import session, storage_root


def cli(module, *args):
    sys.argv = [module, *args]
    runpy.run_module(module, run_name="__main__")


def main(stage, *args):
    if stage.startswith("kafka-") and os.environ.get("IL14_ENVIRONMENT") == "lab":
        os.environ["IL14_BUCKET"] = "il14-kafka-test"
        stage = stage.removeprefix("kafka-")
    check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
    if stage == "stream":
        if len(args) == 2 and args[1] == "fixture" and os.environ["IL14_ENVIRONMENT"] == "lab":
            from fixture import run
            return run(args[0])
        if args == ("positions", "interrupt") and os.environ["IL14_BUCKET"] == "il14-kafka-test":
            from fixture import kafka_interruption
            return kafka_interruption()
        source, = args
        if os.environ.get("IL14_STREAM_MODE") != "available-now":
            raise RuntimeError("Pause continuous queries before enabling bounded Silver")
        if not os.environ.get("KAFKA_BOOTSTRAP_SERVERS"):
            raise RuntimeError("Missing Kafka listener")
        return cli("spark.stream", "--source", source, "--trigger", "available-now")
    if stage == "hourly":
        start, end = args
        return cli("spark.route_hours", "--from-hour", start, "--to-hour", end, "--stop-input", "mbta")
    if stage == "train":
        dataset, version = args
        mode = "mbta-observed" if dataset == "mbta-observed" else "silver"
        return cli("ml.train", "--source", mode, "--dataset-id", dataset, "--model-version", version)
    if stage == "predict":
        return cli("ml.predict", "--model-version", args[0])
    if stage in {"silver", "gold", "report", "observed-refresh"}:
        day, route, *sources = args
        service_date = date.fromisoformat(day)
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", route):
            raise ValueError("Invalid route")
    root = storage_root(None)
    spark = session(f"IL14 {stage}", root)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if stage == "silver":
            from spark.observed_delays import run_batch
            lamp, gtfs = sources
            if not all(uri.startswith(root + "/") for uri in sources):
                raise ValueError("Manifest references a different bucket")
            run_batch(spark, root, lamp, gtfs, service_date, route)
        elif stage == "gold":
            from spark.observed_route_hours import refresh_hours
            refresh_hours(spark, root, service_date=service_date, route_id=route,
                          early_tolerance_seconds=60, late_tolerance_seconds=300)
        elif stage == "report":
            _, summary = observed(spark, root, day, route)
            result(summary)
        elif stage == "observed-refresh":
            refresh(spark, root, scope=(day, route))
        elif stage == "refresh":
            refresh(spark, root, version=args[0])
        elif stage == "verify-hourly":
            from pyspark.sql import functions as F
            from spark.route_hours import utc_hour
            from spark.storage import GOLD_HOURLY, read_hudi_snapshot
            from grafana.refresh_serving import _validate_frame
            start, end = map(utc_hour, args)
            from datetime import datetime, timezone
            from spark.storage import exists, SILVER_DELAYS
            from spark.mbta_live import read_arrivals
            from spark.processing import route_hours
            now = datetime.now(timezone.utc)
            inputs = read_arrivals(spark, root, now)
            if inputs is None:
                raise ValueError("Missing MBTA schedules or predictions in Silver")
            if exists(spark, root + "/" + SILVER_DELAYS):
                simulated = read_hudi_snapshot(spark, root + "/" + SILVER_DELAYS).where("kind='simulated'")
                inputs = inputs.unionByName(simulated, allowMissingColumns=True)
            if inputs.isEmpty():
                raise ValueError("No matched arrival in Silver")
            expected = route_hours(inputs, from_hour=start, to_hour=end, computed_at=now).drop("computed_at")
            if not exists(spark, root + "/" + GOLD_HOURLY):
                if not expected.isEmpty():
                    raise ValueError("Missing Gold table")
                result({"route_hours": 0})
                return
            rows = read_hudi_snapshot(spark, f"{root}/{GOLD_HOURLY}").where(
                (F.col("hour_start") >= F.lit(start)) & (F.col("hour_start") < F.lit(end)))
            actual = _validate_frame(rows, "il14_route_hourly").select(*expected.columns)
            counts = actual.agg(F.count("*"), F.countDistinct("metric_id")).first()
            if counts[0] != counts[1] or expected.count() != counts[0] or not expected.exceptAll(actual).isEmpty():
                raise ValueError("Gold differs from the Silver window or contains duplicate keys")
            result({"route_hours": counts[0]})
        elif stage in ("gate", "evaluate"):
            from ml.common import split_service_dates, validate_model_version
            from ml.train import (MODEL_ROOT, _read_metadata, _reuse_completed_artifact,
                                  latest_simulated_rows, observed_silver_rows)
            dataset, version = args
            uri = f"{root}/{MODEL_ROOT}/{validate_model_version(version)}"
            if stage == "gate":
                if _reuse_completed_artifact(spark, uri, version, dataset):
                    return
                rows = (observed_silver_rows(spark, root) if dataset == "mbta-observed"
                        else latest_simulated_rows(spark, root, dataset))
                days = rows.select("service_date").dropna().distinct().collect()
                train, test = split_service_dates(r.service_date for r in days)
                result({"train_dates": train, "test_dates": test})
            else:
                metadata = _read_metadata(spark, uri + "/metadata.json")
                result(check_metrics(metadata, dataset, version))
        else:
            raise ValueError("Unknown batch stage")
    finally:
        spark.stop()


if __name__ == "__main__":
    main(*sys.argv[1:])
