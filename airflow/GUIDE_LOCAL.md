# IL14 • Laboratoire reproductible sans SSH

## Installation et isolation

Depuis la racine du dépôt, utiliser Docker Desktop Linux, Compose, Python 3 et
PowerShell 7. Prévoir de la mémoire pour les services et les images. Les essais
ont utilisé 8 processeurs logiques, 7,69 Gio alloués à Docker et un Spark limité
à deux CPU et 2 Gio. Éviter de bâtir plusieurs images simultanément.

```powershell
python -B airflow/local/prepare.py
$lab = @('compose','--env-file','airflow/.env.local','-f','airflow/compose.local.yml')
docker @lab config -q
docker @lab up -d --build
docker @lab ps
docker @lab exec -T orchestrator airflow dags list-import-errors
docker @lab exec -T orchestrator airflow pools list
```

Sur une machine où les deux images IL14 ont déjà été construites, `up -d`
réutilise ces images. Reconstruire après une modification de Spark, ML ou du
refresh partagé. Le code Airflow et ses adaptateurs sont montés en lecture seule.
Le laboratoire utilise son réseau privé et ses volumes nommés `il14-lab_*`.
L'initialisation PostgreSQL est destinée à un **volume neuf**. Conserver
`.env.local` avec ces volumes. Les valeurs sont générées localement une seule fois.
Le préparateur régénère la copie du dashboard avec `LAB_MODEL` et les dates
de démonstration. Aucun fichier de D ne change.

| Service | Accès | Rôle |
| --- | --- | --- |
| orchestrator | http://127.0.0.1:18080 | Airflow 3.1, API, scheduler, DAG processor, LocalExecutor, parallélisme 2 |
| spark | /run/il14/spark.sock | Spark 3.5.9, Java 17, Hudi 1.1.1, S3A, JDBC 42.7.10 |
| store | http://127.0.0.1:19001 | MinIO propre au labo, API interne http://store:9000 |
| db | db:5432 | Bases airflow et il14 sur PostgreSQL 15, rôle Grafana de lecture |
| grafana | http://127.0.0.1:13000/d/il14-local | Grafana 11.2.2 en consultation locale, 16 panneaux |

Les comptes admin d'Airflow et Grafana utilisent respectivement LAB_UI et
LAB_ADMIN. LAB_DB, LAB_READ, LAB_STORAGE et LAB_JWT sont réservés aux services.
L'accès anonyme Viewer ne convient qu'au laboratoire lié à la boucle locale.
Le labo n'utilise aucune connexion Airflow enregistrée. Le socket Unix est
partagé par deux conteneurs seulement. Un processus Spark à la fois, délai
maximal de 1 980 secondes avant arrêt du groupe, délai socket 2 650 secondes,
timeout Airflow 50 min. Pools `il14_spark` et `il14_grafana_refresh` d'un slot.
Aucun opérateur différé dans ces DAGs. Le triggerer reste dans la variante historique.

## Données et démarrage des tests

Le Compose démarre des services vides. Pour reproduire exactement les tests de
ce poste, il faut la source MinIO locale du port 9000, les cinq manifests et
archives de novembre, le modèle et les snapshots Hudi correspondants. Cette
commande lit la source et écrit sur **store** seulement. Utiliser le venv du
projet avec python-dotenv. Le script transmet les paramètres par entrée
standard sans les afficher. Pour Kafka, Python doit aussi disposer de jsonschema
avec validation des formats.

```powershell
.\.venv\Scripts\python.exe -B airflow/local/load_data.py
python -B -c "import json;print(json.dumps([json.load(open(x)) for x in ['contracts/vehicle_position.example.json','spark/fixtures/mbta-matched.json']]))" | docker exec -i il14-lab-orchestrator-1 python -B /opt/local/put_fixture.py
```

Sur un nouvel environnement, créer le bucket il14-test dans le MinIO du labo
si le chargeur n'est pas utilisé. Prévoir une référence GTFS et les fichiers
LAMP avant un test hors ligne. Le DAG quotidien normal peut télécharger les
archives absentes. Le chargeur refuse un bucket existant sauf avec `--resume`
après copie interrompue, avant toute écriture métier. Les identifiants de
la source ne sont pas enregistrés dans le conteneur de destination.

Les entrées `fixtures/positions` et `fixtures/mbta` contiennent les exemples
du dépôt. Dans le laboratoire seulement, le paramètre `input_mode=fixture`
remplace la lecture Kafka par un flux fichier Spark. Il conserve la validation,
les clés, les fonctions foreachBatch et les écritures Hudi de C. La seconde
écriture de position déclenche une exception unique après upsert. Attendre le
retry. Ne pas réinitialiser les checkpoints. Le flux Kafka standard reste le
choix par défaut. Ne jamais mélanger un flux réel et cette fixture dans les
mêmes tables. Le laboratoire sépare les buckets par défaut.

## Kafka privé et parcours de validation

À la racine, après prepare.py, utiliser la commande complète suivante pour inclure Kafka.
Garder le nom du projet il14-lab. Le port hôte 9092 reste hors du circuit.
Sur un nouveau clone, vérifier les prérequis de [partage Git](PARTAGE.md).

```powershell
$lab = @('compose','--env-file','airflow/.env.local','-f','airflow/compose.local.yml','-f','airflow/compose.broker.yml')
docker @lab config -q
docker @lab up -d --build
docker @lab ps -a
foreach($topic in 'positions_vehicules','horaires_theoriques','predictions_arrets'){docker exec il14-lab-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1 --config retention.ms=604800000}
python -B airflow/local/kafka_seed.py
```

Attendre Kafka healthy avant la création des topics. Le service broker-init doit sortir avec le code 0.
Le producteur valide les trois JSON hors publication puis avec --publish.
La vérification porte aussi sur le réseau et l'absence de publication de ports.

**Reproduction des mesures de novembre sur volumes dédiés.** Laisser LAB_UNIFIED
absent. Charger les données historiques du paragraphe précédent, vérifier le
modèle et les publications historique et ML. Initialiser une seule fois le bucket
Kafka avec les dépendances de reporting. Les données live y seront exclusivement
issues de Kafka. Ne pas actualiser en parallèle le modèle ou les jours historiques
du premier bucket. Cette copie est figée et les deux scénarios utilisent la même
base de présentation. Le mode séparé sert aux tests de rejeu.

```powershell
docker @lab exec -T orchestrator python -B /opt/local/kafka_store.py
python -B airflow/local/kafka_seed.py --publish
python -B airflow/local/rehearse.py kafka_silver
# Attendre success, y compris la reprise des positions
python -B airflow/local/rehearse.py kafka_hourly
# Attendre success puis rejouer exactement la même position
python -B airflow/local/kafka_seed.py --publish --position-only
docker @lab exec -T orchestrator airflow dags test il14_silver 2026-11-21T18:01:00Z
docker @lab exec -T orchestrator airflow dags test il14_hourly 2026-11-22T01:10:00Z
python -B airflow/local/check_grafana.py
Get-Content -Raw airflow/tests/lab_contracts.py | docker exec -i il14-lab-orchestrator-1 python -B -
docker @lab exec -T orchestrator airflow dags pause --treat-dag-id-as-regex -y '^once_'
```

**Pour travailler sur un nouveau poste sans les anciennes archives.** Sur volumes
neufs seulement, ajouter LAB_UNIFIED=true au fichier privé .env.local avant le
premier démarrage. Le démarrage unifié crée il14-test s'il manque.
Les quatre traitements partagent alors cette
racine. Ne pas utiliser seed, les fixtures, kafka_store ou les copies @once.
Créer les topics puis publier les exemples comme ci-dessus. Tester Silver et Gold
aux dates indiquées. Pour ML planifié, suivre le protocole simulateur ci-dessous.
Pour un test manuel sur observations, charger cinq jours avec le DAG quotidien.
Sélectionner la version et l'intervalle dans la copie Grafana.
Cette variante a été vérifiée au niveau du routage uniquement. Les données de
novembre et le contenu des volumes ne sont pas distribués avec Git.

## Installation indépendante de contrôle

Dans un clone avec les deux dépendances de PARTAGE.md, utiliser Compose avec
support de !override (version testée 5.6.0), Docker Linux et Python 3. Exécuter
depuis la racine. Le projet il14-proof doit être neuf pour la première recette.
Les clients Docker partagent le cache d'images uniquement. Prévoir les ressources
pour une deuxième pile si il14-lab tourne déjà.

```powershell
python -B airflow/local/prepare.py
$p = @('compose','-p','il14-proof','--env-file','airflow/.env.local','-f','airflow/compose.local.yml','-f','airflow/compose.broker.yml','-f','airflow/compose.repro.yml')
docker @p config -q
docker @p up -d --build
docker @p ps -a
docker @p exec -T orchestrator airflow dags list-import-errors
docker @p exec -T orchestrator airflow pools list
```

Airflow écoute sur 28080, Grafana sur 23000 et la console MinIO sur 29001.
Le projet de contrôle démarre en mode unifié avec un bucket vide. Les topics
métier et les données ne sont pas fournis. Les commandes ci-dessous ciblent
il14-lab uniquement. Ne pas les exécuter dans il14-proof.

## Historique simulateur pour le ML quotidien

Le scheduler local exige la variable Airflow il14_sim_dataset au format sim:<run-id>.
Le mode manuel accepte le paramètre dataset_id. Garder ML suspendu jusqu'au
contrôle des cinq dates. Ne pas réutiliser le même identifiant pour d'autres entrées.

La recette de décembre a utilisé le fichier simulator/replay.py de l'objet Git
9fa6e81, branche origin/hamzakun57-student-d-mllib-grafana-pipeline. Ce fichier
est lu sans fusion. Il faut disposer de cet objet et du ZIP GTFS exact, qui
peut ne plus être celui publié par MBTA. Le script vérifie les deux empreintes.
Le poste Python doit proposer python-dotenv, jsonschema et les fuseaux IANA.
Le ZIP peut être placé avant exécution sous airflow/.validation/sim13/MBTA_GTFS.zip.
Les fichiers générés restent privés. Ne lancer qu'une fois sur un répertoire de
test neuf. Les métadonnées d'offset sont synthétiques pour ce chargement hors
Kafka. Aucune publication supplémentaire au broker. Attendre la fin des jobs
Spark avant d'utiliser directement le conteneur.

```powershell
python -B airflow/local/sim_events.py
docker cp airflow/.validation/sim13 il14-lab-spark-1:/tmp/il14sim13
docker exec il14-lab-spark-1 python -B /app/local/sim_silver.py file:///tmp/il14sim13 sim:il14-dec07-11
# Seulement si les cinq dates, l'effectif et le split ont été validés
docker exec il14-lab-orchestrator-1 airflow variables set il14_sim_dataset sim:il14-dec07-11
docker exec il14-lab-orchestrator-1 airflow dags unpause il14_ml
# Après la réussite du run scheduled, suspendre et adapter la version à la date logique
docker exec il14-lab-orchestrator-1 airflow dags pause il14_ml
python -B airflow/local/check_grafana.py --sim-model il14-dec07-11-20261213T020000Z
```

La copie du dashboard propose Model version. Le refresh ML du laboratoire
actualise exclusivement les deux relations de la version demandée. Les requêtes
simulées attendent les dates de décembre de cette recette. Le contrôle ne
démontre pas la publication Kafka du simulateur par A.

## Déclenchements manuels et scheduler

Pour les tests CLI, attendre la fin des autres runs et choisir une date logique
qui n'a pas déjà été utilisée sur ce DAG. La date du modèle ci-dessous réutilise
l'artefact existant si présent. Ces tests écrivent dans le laboratoire.

```powershell
docker @lab exec -T orchestrator airflow dags test -c '{"input_mode":"fixture"}' il14_silver 2026-11-21T18:01:00Z
docker @lab exec -T orchestrator airflow dags test -c '{"input_mode":"fixture"}' il14_hourly 2026-11-22T01:10:00Z
docker @lab exec -T orchestrator airflow dags test -c '{"dataset_id":"mbta-observed"}' il14_ml 2026-12-12T02:00:00Z
docker @lab exec -T orchestrator airflow dags test -c '{"service_date":"2026-11-16","route_id":"1"}' il14_daily_historical 2026-11-17T17:00:00Z
```

Pour tester le scheduler sur un laboratoire initialisé, créer une copie à la
fois et attendre son succès avant la suivante. Chaque copie a sa propre date
logique et une seule échéance @once. Les copies ne sont pas versionnées.
Les DAGs métier gardent leurs crons et leur état suspendu.

```powershell
python -B airflow/local/rehearse.py silver
python -B airflow/local/rehearse.py daily
python -B airflow/local/rehearse.py ml
python -B airflow/local/rehearse.py hourly
docker @lab exec -T orchestrator airflow dags list-runs once_hourly
docker @lab exec -T spark python -B /app/local/hudi_check.py
python -B airflow/local/check_grafana.py
```

Exécuter la preuve Hudi lorsque le runtime est libre. Elle crée une table de
test unique sous validation/ et ne supprime rien. Pour le mode périodique
réel, vérifier les données, écarter tout writer concurrent et utiliser le
bouton de pause du DAG choisi dans Airflow après accord. La fréquence Silver
est une cible. Les JVM locales peuvent prendre plus d'une minute.

## Dépannage et intégration collective

- Scheduler absent ou erreur d'import — vérifier `docker @lab logs --tail 80 orchestrator`
  et `airflow dags list-import-errors`. Les échecs définitifs produisent IL14_FAILURE.
- Spark en erreur — `docker @lab logs --tail 80 spark`. Le retour non nul remonte
  à Airflow. Vérifier les limites mémoire et le socket. Les jobs hors wrapper
  ne participent pas au verrou.
- Pas de données Gold — vérifier les snapshots Silver, la fenêtre UTC et le
  rapprochement des arrivées. Une fenêtre réellement vide ignore le refresh.
  Si une source publiée manque, le refresh doit échouer avant le remplacement.
- Dashboard vide — vérifier les dates, LAB_MODEL, la datasource il14-postgres,
  les permissions de lecture et les sept tables. Le mode observé seul ne crée
  pas les relations live. Un état de fraîcheur périmée est normal pour novembre.
- Broker optionnel — `compose.broker.yml` décrit un broker privé Kafka 3.9.1
  sans création automatique de topics. Son démarrage, les topics et les producteurs
  sont distincts des essais sur fichiers. Aucun déploiement VPS.
- Proposition pour le Compose collectif — reprendre les services Airflow et
  Spark, conserver un réseau commun, remplacer les destinations de test par
  des alias validés, séparer les droits des bases, monter les secrets et ajouter
  les services A et Bronze continu. Le consommateur Bronze reste indépendant
  du stream de C. Ne pas démarrer ce consommateur avec les paramètres du poste
  sans validation des destinations. Le Compose racine n'est pas modifié.
