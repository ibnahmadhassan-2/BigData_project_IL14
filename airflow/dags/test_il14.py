from airflow.sdk import dag, task
from datetime import datetime, timezone


@dag(
    dag_id="test_il14",
    description="Test de fonctionnement Airflow IL14",
    schedule=None,
    start_date=datetime(2026, 12, 10, tzinfo=timezone.utc),
    catchup=False,
    tags=["il14", "test"]
)
def test_workflow():

    @task
    def extraction():
        print("Extraction des donnees : OK")

    @task
    def traitement():
        print("Traitement des donnees : OK")

    @task
    def stockage():
        print("Stockage des donnees : OK")

    extraction() >> traitement() >> stockage()


test_workflow()