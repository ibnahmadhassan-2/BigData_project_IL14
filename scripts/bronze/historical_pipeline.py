import argparse
import hashlib
import logging
import tempfile
import json

import pyarrow.parquet as pq
import pyarrow.compute as pc

from datetime import date, timedelta
from pathlib import Path

import requests
from botocore.exceptions import ClientError

from scripts.common.config import MINIO_BUCKET
from scripts.common.minio_client import get_minio_client


BASE_URL = "https://performancedata.mbta.com/lamp"
CHUNK_SIZE = 1024 * 1024

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s"
)

logger = logging.getLogger(__name__)


def download_file(url, destination):
    """Download the original file and calculate its SHA-256."""

    logger.info("Downloading %s", url)

    sha256 = hashlib.sha256()
    size = 0

    with requests.get(
        url,
        stream=True,
        timeout=(15, 120)
    ) as response:

        response.raise_for_status()

        expected_size = response.headers.get("Content-Length")
        etag = response.headers.get("ETag", "")

        with open(destination, "wb") as file:
            for chunk in response.iter_content(CHUNK_SIZE):
                if chunk:
                    file.write(chunk)
                    sha256.update(chunk)
                    size += len(chunk)

    if expected_size and size != int(expected_size):
        raise RuntimeError("Incomplete download")

    # Verify the Parquet file signature.
    with open(destination, "rb") as file:
        if size < 8 or file.read(4) != b"PAR1":
            raise ValueError("Invalid Parquet file")

        file.seek(-4, 2)

        if file.read(4) != b"PAR1":
            raise ValueError("Invalid Parquet footer")

    return {
        "sha256": sha256.hexdigest(),
        "etag": etag,
        "size": size,
    }


def get_existing_object(client, key):
    """Check whether an object already exists."""

    try:
        return client.head_object(
            Bucket=MINIO_BUCKET,
            Key=key
        )

    except ClientError as error:

        code = error.response["Error"]["Code"]

        if code in ("404", "NoSuchKey", "NotFound"):
            return None

        raise


def store_file(client, path, key, metadata):
    """Store a file without duplicating identical content."""

    existing = get_existing_object(client, key)

    if existing is not None:

        existing_hash = existing.get(
            "Metadata", {}
        ).get("sha256")

        if (
            existing_hash == metadata["sha256"]
            and existing["ContentLength"] == metadata["size"]
        ):
            logger.info("Already stored: %s", key)
            return key

        # Do not silently overwrite historical data.
        raise RuntimeError(
            f"Existing object has different content: {key}"
        )

    with open(path, "rb") as file:

        client.put_object(
            Bucket=MINIO_BUCKET,
            Key=key,
            Body=file,
            ContentLength=metadata["size"],
            ContentType="application/octet-stream",
            Metadata={
                "sha256": metadata["sha256"],
                "source-etag": metadata["etag"],
            },
            IfNoneMatch="*",
        )

    stored = get_existing_object(client, key)

    if (
        stored is None
        or stored["ContentLength"] != metadata["size"]
        or stored.get("Metadata", {}).get("sha256")
        != metadata["sha256"]
    ):
        raise RuntimeError(f"Upload verification failed: {key}")

    logger.info("Successfully stored: %s", key)

    return key


def ingest_lamp(client, service_date, directory):
    """Download and store a daily MBTA LAMP file."""

    filename = service_date.strftime("%Y%m%d") + ".parquet"

    url = f"{BASE_URL}/bus_vehicle_events/{filename}"

    key = (
        f"bronze/lamp/"
        f"service_date={service_date.isoformat()}/"
        f"{filename}"
    )

    path = directory / filename

    metadata = download_file(url, path)

    return store_file(client, path, key, metadata)


def ingest_gtfs(client, year, directory):
    """Store one GTFS stop_times file per content version."""

    url = (
        f"{BASE_URL}/gtfs_archive/"
        f"{year}/stop_times.parquet"
    )

    path = directory / "stop_times.parquet"

    metadata = download_file(url, path)

    key = (
        f"reference/gtfs/"
        f"{metadata['sha256']}/"
        f"stop_times.parquet"
    )

    return store_file(client, path, key, metadata)


def get_manifest_key(service_date):

    return (
        f"bronze/manifests/"
        f"service_date={service_date.isoformat()}/"
        "manifest.json"
    )


def get_object_info(client, key):

    obj = get_existing_object(client, key)

    if obj is None:
        raise RuntimeError(f"Missing object: {key}")

    sha256 = obj.get("Metadata", {}).get("sha256")

    if not sha256:
        raise RuntimeError(f"Missing SHA-256: {key}")

    return {
        "key": key,
        "uri": f"s3a://{MINIO_BUCKET}/{key}",
        "sha256": sha256,
        "size": obj["ContentLength"],
    }


def validate_historical_files(
    client,
    service_date,
    lamp_key,
    gtfs_key,
    directory
):

    lamp_path = directory / "validation_lamp.parquet"
    gtfs_path = directory / "validation_gtfs.parquet"

    client.download_file(
        MINIO_BUCKET,
        lamp_key,
        str(lamp_path)
    )

    client.download_file(
        MINIO_BUCKET,
        gtfs_key,
        str(gtfs_path)
    )

    lamp_file = pq.ParquetFile(lamp_path)
    gtfs_file = pq.ParquetFile(gtfs_path)

    required_lamp = {
        "service_date",
        "route_id",
        "trip_id_gtfs",
        "stop_id",
        "gtfs_stop_sequence",
        "tm_actual_arrival_dt",
    }

    required_gtfs = {
        "trip_id",
        "stop_id",
        "stop_sequence",
        "arrival_time",
        "gtfs_active_date",
        "gtfs_end_date",
    }

    missing_lamp = (
        required_lamp - set(lamp_file.schema_arrow.names)
    )

    missing_gtfs = (
        required_gtfs - set(gtfs_file.schema_arrow.names)
    )

    if missing_lamp or missing_gtfs:
        raise RuntimeError(
            f"Missing columns: "
            f"LAMP={missing_lamp}, GTFS={missing_gtfs}"
        )

    lamp_dates = pq.read_table(
        lamp_path,
        columns=["service_date"]
    )

    lamp_rows = lamp_file.metadata.num_rows

    valid_lamp_rows = pc.sum(
        pc.cast(
            pc.fill_null(
                pc.equal(
                    lamp_dates["service_date"],
                    service_date
                ),
                False
            ),
            "int64"
        )
    ).as_py() or 0

    if lamp_rows == 0 or valid_lamp_rows != lamp_rows:
        raise RuntimeError(
            f"Invalid LAMP service date: {service_date}"
        )

    date_number = int(service_date.strftime("%Y%m%d"))

    valid_gtfs_rows = 0

    for batch in gtfs_file.iter_batches(
        batch_size=100000,
        columns=[
            "gtfs_active_date",
            "gtfs_end_date"
        ]
    ):

        mask = pc.and_(
            pc.less_equal(batch.column(0), date_number),
            pc.greater_equal(batch.column(1), date_number)
        )

        valid_gtfs_rows += (
            pc.sum(
                pc.cast(
                    pc.fill_null(mask, False),
                    "int64"
                )
            ).as_py() or 0
        )

    if valid_gtfs_rows == 0:
        raise RuntimeError(
            f"No GTFS coverage for {service_date}"
        )

    return {
        "schema_valid": True,
        "service_date_valid": True,
        "lamp_rows": lamp_rows,
        "gtfs_total_rows": gtfs_file.metadata.num_rows,
        "gtfs_valid_rows": valid_gtfs_rows,
        "gtfs_coverage_valid": True,
    }


def load_manifest(client, service_date):

    key = get_manifest_key(service_date)

    if get_existing_object(client, key) is None:
        return None

    response = client.get_object(
        Bucket=MINIO_BUCKET,
        Key=key
    )

    with response["Body"] as body:
        manifest = json.loads(body.read())

    if manifest["service_date"] != service_date.isoformat():
        raise RuntimeError("Invalid manifest service date")

    # Verify that the referenced objects still exist
    # and have the expected metadata.

    for source in ("lamp", "gtfs"):

        expected = manifest[source]

        actual = get_object_info(
            client,
            expected["key"]
        )

        if (
            actual["sha256"] != expected["sha256"]
            or actual["size"] != expected["size"]
        ):
            raise RuntimeError(
                f"Manifest integrity error: {source}"
            )

    logger.info("Existing manifest reused: %s", key)

    return manifest


def create_manifest(
    client,
    service_date,
    lamp_key,
    gtfs_key,
    validation
):

    key = get_manifest_key(service_date)

    manifest = {
        "schema_version": 1,
        "service_date": service_date.isoformat(),
        "lamp": get_object_info(client, lamp_key),
        "gtfs": get_object_info(client, gtfs_key),
        "validation": validation,
    }

    content = json.dumps(
        manifest,
        indent=2,
        sort_keys=True
    ).encode("utf-8")

    try:

        client.put_object(
            Bucket=MINIO_BUCKET,
            Key=key,
            Body=content,
            ContentType="application/json",
            ContentLength=len(content),
            IfNoneMatch="*",
        )

    except ClientError as error:

        if error.response["Error"]["Code"] not in (
            "412",
            "PreconditionFailed"
        ):
            raise

        existing = load_manifest(client, service_date)

        if existing != manifest:
            raise RuntimeError(
                f"Conflicting manifest: {key}"
            )

        return existing

    logger.info("Manifest created: %s", key)

    return manifest

def run_pipeline(start_date, end_date):

    if start_date > end_date:
        raise ValueError("Invalid date range")

    client = get_minio_client()

    gtfs_versions = {}
    manifests = []

    current_date = start_date

    while current_date <= end_date:

        # Reuse the original association on retries.
        manifest = load_manifest(client, current_date)

        if manifest is not None:

            manifests.append(manifest)

            current_date += timedelta(days=1)

            continue

        with tempfile.TemporaryDirectory() as temp:

            directory = Path(temp)

            lamp_key = ingest_lamp(
                client,
                current_date,
                directory
            )

            year = current_date.year

            if year not in gtfs_versions:

                gtfs_versions[year] = ingest_gtfs(
                    client,
                    year,
                    directory
                )

            gtfs_key = gtfs_versions[year]

            validation = validate_historical_files(
                client,
                current_date,
                lamp_key,
                gtfs_key,
                directory
            )

            manifest = create_manifest(
                client,
                current_date,
                lamp_key,
                gtfs_key,
                validation
            )

            manifests.append(manifest)

            logger.info(
                "Date=%s | LAMP=%s | GTFS=%s | VALIDATED",
                current_date,
                manifest["lamp"]["uri"],
                manifest["gtfs"]["uri"],
            )

        current_date += timedelta(days=1)

    return manifests


def main():

    parser = argparse.ArgumentParser(
        description="IL14 Bronze historical ingestion"
    )

    parser.add_argument(
        "--start-date",
        required=True,
        type=date.fromisoformat
    )

    parser.add_argument(
        "--end-date",
        type=date.fromisoformat
    )

    args = parser.parse_args()

    run_pipeline(
        args.start_date,
        args.end_date or args.start_date
    )


if __name__ == "__main__":
    main()
