"""Only the private Compose network and dedicated volumes are valid in lab mode."""
import os


def check_storage(endpoint, bucket):
    if (os.environ.get("IL14_ENVIRONMENT") != "lab" or endpoint != "http://store:9000"
            or bucket not in ("il14-test", "il14-kafka-test")):
        raise ValueError("Unexpected lab storage")


def check_serving():
    check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
    if os.environ["IL14_GRAFANA_DB_URL"] != "postgresql://db:5432/il14":
        raise ValueError("Unexpected lab database")
