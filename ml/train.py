"""Train and evaluate the reproducible v1 simulated-delay MLlib model."""

import argparse
import json
import math
import re
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from ml.common import (
    FEATURE_COLUMNS,
    SOURCE_COLUMNS,
    add_schedule_features,
    split_service_dates,
    validate_historical_dataset_id,
    validate_model_version,
)
from ml.historical import (
    HISTORICAL_COLUMNS,
    HistoricalColumnConfig,
    historical_column_config,
    historical_mbta_rows,
    historical_source_manifest,
)
from spark.storage import SILVER_DELAYS, exists, hadoop_path, read_hudi_snapshot, session, storage_root

MODEL_ROOT = "models/delay_v1"
MODEL_COLUMNS = ("scheduled_local_hour", "scheduled_local_day_of_week")
DATASET_ID_PATTERN = re.compile(r"^sim:[a-z0-9]+(?:-[a-z0-9]+)*$")
OBSERVED_SILVER_DELAYS = "silver/mbta_observed_stop_delays_v1"
OBSERVED_DATASET_ID = "mbta-observed"
OBSERVED_INPUT_COLUMNS = (
    "dataset_id", "stop_key", "route_id", "trip_id", "stop_id", "stop_sequence",
    "service_date", "actual_arrival_at", "scheduled_arrival_at", "delay_seconds",
)
EXTREME_DELAY_THRESHOLD_SECONDS = 1800


def model_pipeline():
    from pyspark.ml import Pipeline
    from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
    from pyspark.ml.regression import RandomForestRegressor

    route_index = StringIndexer(inputCol="route_id", outputCol="route_index", handleInvalid="keep")
    route_encoder = OneHotEncoder(
        inputCol="route_index",
        outputCol="route_vector",
        handleInvalid="keep",
        dropLast=False,
    )
    features = VectorAssembler(
        inputCols=["route_vector", "stop_sequence", "scheduled_local_hour",
                   "scheduled_local_day_of_week"],
        outputCol="features",
        handleInvalid="error",
    )
    regressor = RandomForestRegressor(
        featuresCol="features",
        labelCol="delay_seconds",
        predictionCol="predicted_delay_seconds",
        seed=42,
        numTrees=64,
        maxDepth=8,
    )
    return Pipeline(stages=[route_index, route_encoder, features, regressor])


def zero_delay_baseline_mae(holdout_rows):
    from pyspark.ml.evaluation import RegressionEvaluator
    from pyspark.sql import functions as F

    baseline = holdout_rows.withColumn("_zero_delay_baseline", F.lit(0.0))
    evaluator = RegressionEvaluator(
        labelCol="delay_seconds",
        predictionCol="_zero_delay_baseline",
        metricName="mae",
    )
    return float(evaluator.evaluate(baseline))


def holdout_metrics(scored_rows):
    from pyspark.ml.evaluation import RegressionEvaluator
    from pyspark.sql import functions as F

    evaluator = RegressionEvaluator(
        labelCol="delay_seconds",
        predictionCol="predicted_delay_seconds",
        metricName="mae",
    )
    ordinary_rows = scored_rows.where(
        F.abs(F.col("delay_seconds")) <= F.lit(EXTREME_DELAY_THRESHOLD_SECONDS)
    )
    ordinary_count = ordinary_rows.count()
    if ordinary_count == 0:
        raise ValueError("Holdout has no rows within the +/-1800 second delay threshold")
    return {
        "model_mae_seconds": float(evaluator.evaluate(scored_rows)),
        "zero_delay_baseline_mae_seconds": zero_delay_baseline_mae(scored_rows),
        "model_mae_without_extreme_delays_seconds": float(evaluator.evaluate(ordinary_rows)),
        "zero_delay_baseline_mae_without_extreme_delays_seconds": zero_delay_baseline_mae(
            ordinary_rows
        ),
        "holdout_rows_without_extreme_delays": ordinary_count,
        "extreme_delay_threshold_seconds": EXTREME_DELAY_THRESHOLD_SECONDS,
    }


def latest_simulated_rows(spark, root, dataset_id):
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    source = read_hudi_snapshot(spark, f"{root}/{SILVER_DELAYS}")
    missing = sorted(set(SOURCE_COLUMNS) - set(source.columns))
    if missing:
        raise ValueError(f"Silver stop delays is missing contractual columns: {', '.join(missing)}")
    rows = source.where((F.col("dataset_id") == dataset_id) & (F.col("kind") == "simulated"))
    latest = Window.partitionBy("stop_key").orderBy(F.desc("event_time"), F.desc("event_id"))
    latest_rows = (
        rows.withColumn("_latest", F.row_number().over(latest))
        .where(F.col("_latest") == 1)
        .drop("_latest")
    )
    return add_schedule_features(latest_rows).withColumn(
        "delay_seconds", F.col("delay_seconds").cast("double")
    )


def observed_silver_rows(spark, root):
    from pyspark.sql import functions as F

    path = f"{root}/{OBSERVED_SILVER_DELAYS}"
    source = read_hudi_snapshot(spark, path)
    required = {
        "stop_key",
        "service_date",
        "route_id",
        "trip_id",
        "stop_id",
        "stop_sequence",
        "actual_arrival_at",
        "scheduled_arrival_at",
        "delay_seconds",
    }
    missing = sorted(required - set(source.columns))
    if missing:
        raise ValueError(f"Observed Silver is missing columns: {', '.join(missing)}")

    rows = source.select(
        F.lit(OBSERVED_DATASET_ID).alias("dataset_id"),
        F.col("stop_key").cast("string").alias("stop_key"),
        F.col("route_id").cast("string").alias("route_id"),
        F.col("trip_id").cast("string").alias("trip_id"),
        F.col("stop_id").cast("string").alias("stop_id"),
        F.col("stop_sequence").cast("int").alias("stop_sequence"),
        F.col("service_date").cast("string").alias("service_date"),
        F.col("actual_arrival_at").cast("timestamp").alias("actual_arrival_at"),
        F.col("scheduled_arrival_at").cast("timestamp").alias("scheduled_arrival_at"),
        F.col("delay_seconds").cast("double").alias("delay_seconds"),
    )
    required_output = (
        "stop_key", "service_date", "route_id", "trip_id", "stop_id", "stop_sequence",
        "actual_arrival_at", "scheduled_arrival_at", "delay_seconds",
    )
    invalid = None
    for column in required_output:
        condition = F.col(column).isNull()
        invalid = condition if invalid is None else invalid | condition
    delay_difference = (
        F.col("actual_arrival_at").cast("double")
        - F.col("scheduled_arrival_at").cast("double")
        - F.col("delay_seconds")
    )
    invalid = invalid | F.isnan("delay_seconds") | (
        F.abs(delay_difference) > F.lit(1e-6)
    )
    if rows.where(invalid).limit(1).count():
        raise ValueError(
            "Observed Silver contains null required values or delay_seconds does not equal "
            "actual_arrival_at minus scheduled_arrival_at"
        )
    return add_schedule_features(rows)


def _read_metadata(spark, uri):
    if not exists(spark, uri):
        return None
    line = spark.read.text(uri).first()
    if line is None:
        raise ValueError(f"Model metadata is empty: {uri}")
    metadata = json.loads(line.value)
    if not isinstance(metadata, dict):
        raise ValueError(f"Model metadata must be a JSON object: {uri}")
    return metadata


def _write_metadata(spark, uri, metadata):
    fs, path = hadoop_path(spark, uri)
    output = fs.create(path, False)
    try:
        text = json.dumps(metadata, ensure_ascii=False, sort_keys=True) + "\n"
        output.write(bytearray(text.encode("utf-8")))
    finally:
        output.close()


def _reuse_completed_artifact(spark, artifact_uri, model_version, dataset_id):
    if not exists(spark, artifact_uri):
        return False
    metadata = _read_metadata(spark, f"{artifact_uri}/metadata.json")
    if metadata is None or metadata.get("status") != "complete":
        raise FileExistsError(f"Model version already exists but is incomplete: {artifact_uri}")
    if metadata.get("model_version") != model_version or metadata.get("dataset_id") != dataset_id:
        raise FileExistsError(f"Model version already belongs to a different training artifact: {artifact_uri}")
    for relative in ("model", "test_rows"):
        if not exists(spark, f"{artifact_uri}/{relative}"):
            raise ValueError(f"Completed model artifact is missing {relative}: {artifact_uri}")
    print(f"Reusing completed model artifact {artifact_uri}")
    return True


def train(
    spark,
    root,
    dataset_id,
    model_version,
    *,
    source_mode="silver",
    event_files=None,
    gtfs_stop_times=None,
    historical_columns=None,
):
    from pyspark.sql import functions as F

    model_version = validate_model_version(model_version)
    if source_mode == "silver":
        if not DATASET_ID_PATTERN.fullmatch(dataset_id):
            raise ValueError("--dataset-id for Silver training must be one simulator dataset (sim:<run-id>)")
        input_columns = SOURCE_COLUMNS
        source_manifest = {
            "type": "silver_hudi",
            "path": f"{root}/{SILVER_DELAYS}",
            "filters": {"dataset_id": dataset_id, "kind": "simulated"},
        }
    elif source_mode == "mbta-observed":
        if dataset_id != OBSERVED_DATASET_ID:
            raise ValueError(
                f"Observed Silver uses {OBSERVED_DATASET_ID!r} as provenance, not a source filter"
            )
        input_columns = OBSERVED_INPUT_COLUMNS
        source_manifest = {
            "type": "observed_silver_hudi",
            "path": f"{root}/{OBSERVED_SILVER_DELAYS}",
            "filters": {},
        }
    elif source_mode == "mbta-history":
        validate_historical_dataset_id(dataset_id)
        if historical_columns is not None and not isinstance(historical_columns, HistoricalColumnConfig):
            raise TypeError("historical_columns must be a HistoricalColumnConfig")
        input_columns = HISTORICAL_COLUMNS
        source_manifest = None
    else:
        raise ValueError(f"Unsupported training source: {source_mode}")
    artifact_uri = f"{root}/{MODEL_ROOT}/{model_version}"
    if _reuse_completed_artifact(spark, artifact_uri, model_version, dataset_id):
        return artifact_uri

    if source_mode == "silver":
        delays = latest_simulated_rows(spark, root, dataset_id)
    elif source_mode == "mbta-observed":
        delays = observed_silver_rows(spark, root)
    else:
        columns = historical_columns or HistoricalColumnConfig()
        delays = historical_mbta_rows(
            spark, event_files, gtfs_stop_times, dataset_id, columns
        )
        source_manifest = historical_source_manifest(event_files, gtfs_stop_times, columns)
    delays = delays.persist()
    try:
        date_rows = (
            delays.select(F.col("service_date").cast("string").alias("service_date"))
            .distinct().orderBy("service_date").collect()
        )
        train_dates, holdout_dates = split_service_dates([row.service_date for row in date_rows])
        train_rows = delays.where(F.col("service_date").cast("string").isin(train_dates))
        holdout_rows = delays.where(F.col("service_date").cast("string").isin(holdout_dates))
        if train_rows.limit(1).count() == 0 or holdout_rows.limit(1).count() == 0:
            raise ValueError("Chronological split must contain at least one training and one holdout row")

        fitted = model_pipeline().fit(train_rows)
        evaluated = fitted.transform(holdout_rows).persist()
        try:
            metrics = holdout_metrics(evaluated)
            for name, value in metrics.items():
                if isinstance(value, float) and not math.isfinite(value):
                    raise ValueError(f"Training metric {name} must be finite")
                if isinstance(value, float) and value < 0:
                    raise ValueError(f"Training metric {name} must be non-negative")

            train_count = train_rows.count()
            holdout_count = holdout_rows.count()
            test_rows = holdout_rows.select(*input_columns, *MODEL_COLUMNS)
            stage_uri = f"{root}/{MODEL_ROOT}/.staging/{model_version}-{uuid.uuid4().hex}"
            fs, stage_path = hadoop_path(spark, stage_uri)
            fs.mkdirs(stage_path)
            fitted.write().save(f"{stage_uri}/model")
            test_rows.write.mode("errorifexists").parquet(f"{stage_uri}/test_rows")
            metadata = {
                "status": "complete",
                "artifact_version": 1,
                "model_version": model_version,
                "dataset_id": dataset_id,
                "source": source_manifest,
                "created_at": datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z"),
                "train_dates": train_dates,
                "holdout_dates": holdout_dates,
                "train_rows": train_count,
                "holdout_rows": holdout_count,
                "features": list(FEATURE_COLUMNS),
                "algorithm": "RandomForestRegressor",
                "seed": 42,
                "metrics": {
                    **metrics,
                },
                "model_path": "model",
                "test_rows_path": "test_rows",
            }
            _write_metadata(spark, f"{stage_uri}/metadata.json", metadata)
            final_fs, final_path = hadoop_path(spark, artifact_uri)
            if final_fs.exists(final_path):
                raise FileExistsError(f"Model version appeared during training: {artifact_uri}")
            if not final_fs.rename(stage_path, final_path):
                raise IOError(f"Could not publish staged model artifact to {artifact_uri}")
            print(
                f"TRAIN_DATES={','.join(train_dates)}"
            )
            print(
                f"HOLDOUT_DATES={','.join(holdout_dates)}; TRAIN_ROWS={train_count}; "
                f"HOLDOUT_ROWS={holdout_count}"
            )
            print(
                f"Completed model {model_version}: holdout MAE="
                f"{metrics['model_mae_seconds']:.3f}s, zero-delay baseline MAE="
                f"{metrics['zero_delay_baseline_mae_seconds']:.3f}s, MAE without "
                f"extreme delays={metrics['model_mae_without_extreme_delays_seconds']:.3f}s "
                f"on {metrics['holdout_rows_without_extreme_delays']} rows"
            )
            return artifact_uri
        finally:
            evaluated.unpersist()
    finally:
        delays.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dataset-id")
    parser.add_argument("--model-version", required=True)
    parser.add_argument(
        "--source",
        choices=("silver", "mbta-history", "mbta-observed"),
        default="silver",
        help="Use simulated Silver rows or the offline historical MBTA Parquet sources",
    )
    parser.add_argument(
        "--event-parquet",
        action="append",
        help="Local bus_vehicle_events Parquet file; repeat for each service date in MBTA history mode",
    )
    parser.add_argument(
        "--gtfs-stop-times",
        help="Local 2026 GTFS stop_times Parquet file required in MBTA history mode",
    )
    parser.add_argument(
        "--historical-columns",
        type=Path,
        help="Optional JSON mapping for event and GTFS Parquet column names",
    )
    parser.add_argument("--local-root", type=Path, help="Use an isolated local Hudi directory")
    args = parser.parse_args()
    if args.source == "mbta-observed":
        if args.dataset_id not in (None, OBSERVED_DATASET_ID):
            parser.error(
                f"--dataset-id is not a source filter in observed mode; use {OBSERVED_DATASET_ID}"
            )
        dataset_id = OBSERVED_DATASET_ID
    else:
        if not args.dataset_id:
            parser.error("--dataset-id is required unless --source mbta-observed is selected")
        dataset_id = args.dataset_id
    if args.source == "mbta-history" and (not args.event_parquet or not args.gtfs_stop_times):
        parser.error("--source mbta-history requires --event-parquet (repeatable) and --gtfs-stop-times")
    try:
        columns = historical_column_config(args.historical_columns)
    except (OSError, ValueError, TypeError) as error:
        parser.error(str(error))
    root = storage_root(args.local_root)
    spark = session("IL14 MLlib delay training", root)
    spark.sparkContext.setLogLevel("WARN")
    try:
        train(
            spark,
            root,
            dataset_id,
            args.model_version,
            source_mode=args.source,
            event_files=args.event_parquet,
            gtfs_stop_times=args.gtfs_stop_times,
            historical_columns=columns,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
