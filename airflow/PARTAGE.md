# Partage Git de la partie Airflow

Branche feat/student-b-airflow, base ab26cec. Ce document recense les 54 fichiers
Airflow à ajouter, y compris le présent manifeste. Le .gitkeep est déjà suivi.
Le dossier .validation, les profils, les captures, les mots de passe, les logs,
les clés et les données Docker restent locaux. Ne pas versionner la sauvegarde privée.

## Deux dépendances incluses dans la livraison

Les deux fichiers suivants étaient présents localement et absents du commit.
Ils sont ajoutés explicitement au lot sans réécriture du code. Le clone local a testé ces deux fichiers.

La reproduction du jeu simulateur (facultative pour installer les services)
nécessite aussi l'objet Git 9fa6e81 et le ZIP GTFS de décembre. Ne pas ajouter
le ZIP ni la copie de simulator/replay.py au lot Airflow.

- scripts/common/historical_targets.py est requis par Dockerfile.spark et la variante historique.
- scripts/bronze/historical_pipeline.py fournit les manifests, les horaires et l'ingestion du DAG quotidien.

La règle locale airflow/.gitattributes conserve les fins de lignes LF des scripts.
Aucune nécessité de joindre le .gitattributes racine ni les modifications du
consommateur Bronze, de la configuration racine, de docs ou de grafana.

## Liste exacte

```text
airflow/.env.example
airflow/.gitattributes
airflow/.gitignore
airflow/Dockerfile.airflow
airflow/Dockerfile.airflow.dockerignore
airflow/Dockerfile.spark
airflow/Dockerfile.spark-ssh
airflow/Dockerfile.spark-ssh.dockerignore
airflow/Dockerfile.spark.dockerignore
airflow/DOCUMENTATION_TECHNIQUE.md
airflow/GUIDE_LOCAL.md
airflow/PARTAGE.md
airflow/README.md
airflow/VALIDATION_LAB.md
airflow/VALIDATION_LOCALE.md
airflow/airflow-entrypoint.sh
airflow/airflow_jobs.py
airflow/compose.broker.yml
airflow/compose.local.yml
airflow/compose.repro.yml
airflow/compose.serving.local.yml
airflow/compose.vps.yml
airflow/dags/il14_daily_historical.py
airflow/dags/il14_lib.py
airflow/dags/il14_workflows.py
airflow/dags/test_il14.py
airflow/dags/test_spark.py
airflow/docker-compose.yml
airflow/il14_reporting.py
airflow/local/boot.sh
airflow/local/check_grafana.py
airflow/local/datasource.yml
airflow/local/fixture.py
airflow/local/hudi_check.py
airflow/local/init.sh
airflow/local/kafka_seed.py
airflow/local/kafka_store.py
airflow/local/load_data.py
airflow/local/prepare.py
airflow/local/put_fixture.py
airflow/local/rehearse.py
airflow/local/seed.py
airflow/local/sim_events.py
airflow/local/sim_silver.py
airflow/local/targets.py
airflow/local/worker.py
airflow/requirements-airflow.txt
airflow/spark-entrypoint.sh
airflow/tests/calendar_probe.py
airflow/tests/check_airflow.py
airflow/tests/check_runtime.py
airflow/tests/lab_contracts.py
airflow/tests/test_il14.py
airflow/tests/timeout_probe.py
```

## Vérifier la livraison après un clone

Exécuter depuis la racine. Le manifeste contient 54 nouveaux chemins Airflow.
Les deux modules Python sont contrôlés séparément. Le .gitkeep préexistant ne
compte pas dans les 56 nouveaux fichiers.

```powershell
$files = @(Get-Content airflow/PARTAGE.md | Where-Object { $_ -match '^airflow/[^ ]+$' })
if ($files.Count -ne 54) { throw 'Inventaire différent' }
git ls-files --error-unmatch -- $files scripts/common/historical_targets.py scripts/bronze/historical_pipeline.py
git status --short --branch
```

Voir [la documentation technique](DOCUMENTATION_TECHNIQUE.md) pour le démarrage.
