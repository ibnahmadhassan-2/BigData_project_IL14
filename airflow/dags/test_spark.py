from datetime import datetime, timezone, timedelta

from airflow.sdk import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator
from airflow.providers.ssh.hooks.ssh import SSHHook

with DAG(
    dag_id="test_spark",
    description="Test integration Airflow Spark IL14",
    start_date=datetime(2026, 12, 10, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["il14", "spark", "test"],
) as dag:

    spark_hook = SSHHook(
        remote_host="spark-runtime",
        username="spark",
        key_file="/home/airflow/.ssh/il14_spark_key",
        conn_timeout=30,
        cmd_timeout=120,
    )

    spark_hook.no_host_key_check = False
    spark_hook.allow_host_key_change = False

    test_spark = SSHOperator(
        task_id="execute_spark",
        ssh_hook=spark_hook,
        command=(
            'cd /app && python -c "'
            'from pyspark.sql import SparkSession; '
            "spark = SparkSession.builder.master('local[1]')"
            ".appName('AirflowSparkTest').getOrCreate(); "
            'spark.range(5).show(); '
            'spark.stop()"'
        ),
        retries=1,
        retry_delay=timedelta(seconds=30),
        execution_timeout=timedelta(minutes=3),
        get_pty=True,
    )