"""Destination checks shared by the historical DAG and its Spark runtime."""
import os


def check_storage(endpoint, bucket):
    mode = os.environ["IL14_ENVIRONMENT"]
    if not endpoint or not bucket:
        raise ValueError("Missing historical storage configuration")
    if mode == "local":
        if (endpoint, bucket) != ("http://host.docker.internal:9000", "il14-test"):
            raise ValueError("Unsafe local historical storage destination")
    elif mode != "vps":
        raise ValueError("Unknown historical environment")


def check_serving():
    check_storage(os.environ["IL14_S3_ENDPOINT"], os.environ["IL14_BUCKET"])
    if os.environ["IL14_ENVIRONMENT"] == "local":
        if os.environ["IL14_GRAFANA_DB_URL"] != "postgresql://il14-serving-test:5432/il14":
            raise ValueError("Unsafe local serving database")
    for name in ("IL14_GRAFANA_DB_USER", "IL14_GRAFANA_DB_PASSWORD"):
        if not os.environ.get(name):
            raise ValueError(f"Missing {name}")
