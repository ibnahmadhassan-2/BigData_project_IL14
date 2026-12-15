# IL14 · Orchestrer le suivi des transports publics avec Airflow

**Guide technique de l'étudiant B · Recette du 13 décembre 2026 · Branche `feat/student-b-airflow`**

Pour installer la pile, aller au [chapitre 14](#installation). Pour contrôler les résultats, utiliser le [chapitre 12](#recette) et les [preuves détaillées](VALIDATION_LAB.md). Les commandes PowerShell partent de la racine du dépôt, sauf indication contraire.

## 1. Introduction

IL14 suit des bus de Boston. À partir des positions et des horaires, l'équipe calcule les retards par ligne et par heure, mesure la ponctualité et évalue une prévision de retard. Airflow donne à chaque traitement une échéance, un périmètre de données et un résultat contrôlable. Les événements volumineux restent dans Kafka et MinIO. Airflow transmet des dates, chemins, identifiants de modèle et synthèses.

Le classeur enseignant *Projets_BigData_ADIA_IL_ISSE (1).xlsx*, consulté localement, demande en IL!K18 le chargement quotidien des horaires théoriques et un rapport. Le Guide général (lignes 46, 48 et 66) traite des traitements batch, du réentraînement, des contrôles de qualité, de Compose et des DAGs planifiés. Le DAG quotidien répond à la ligne IL14. La suppression du calendrier Silver et l’ajout du quotidien restent à formaliser dans le [contrat de B](../contracts/team/student-b/README.md).

| Responsabilité | Interface avec l'orchestration |
|---|---|
| [A](../contracts/team/student-a/README.md) | Fournit Kafka, les contrats d'événements et les entrées du simulateur GTFS. |
| B | Configure MinIO et le Lakehouse, conserve les entrées Bronze, lance les jobs, gère les reprises et publie le rapport. |
| [C](../contracts/team/student-c/README.md) | Valide et rapproche les événements, produit Silver et Gold avec Spark et Hudi. |
| [D](../contracts/team/student-d/README.md) | Entraîne et évalue les modèles, expose les résultats par PostgreSQL et Grafana. |

## 2. Architecture générale

```mermaid
flowchart LR
  A[Producteurs de A] --> K[Kafka]
  K --> B[Bronze continu]
  B --> RAW[(Objets bruts MinIO)]
  K --> C[Spark Structured Streaming]
  C --> S[(Silver Hudi)]
  S --> G[(Gold horaire)]
  L[MBTA LAMP et GTFS] --> H[Bronze historique et manifest]
  H --> O[(Silver observé)]
  O --> OG[(Gold observé et couverture)]
  OG --> R[Rapport JSON]
  SIM[Simulateur GTFS hors ligne] --> V[Validation Spark des arrêts]
  V --> S
  S --> ML[MLlib]
  O --> ML
  ML --> M[(Modèle et prédictions)]
  M --> P[(PostgreSQL il14)]
  OG --> P
  G --> P
  S --> P
  P --> F[Grafana]
```

Le graphe représente les interfaces collectives. Bronze continu consomme Kafka indépendamment des streams de C. Le laboratoire a testé Kafka → Spark avec des exemples du dépôt, l'historique via Bronze, et le simulateur via fichier. Il n'inclut pas tous les producteurs de A ni le démarrage de Bronze continu.

```mermaid
flowchart LR
  U[Navigateur] --> API[API Server]
  D[Fichiers DAG] --> DP[DAG Processor]
  DP --> DB[(PostgreSQL airflow)]
  API --> DB
  DB <--> SC[Scheduler]
  SC --> E[LocalExecutor]
  E --> T[Tâches Python]
  T -->|JSON| SO[/Socket Unix partagé/]
  SO --> W[Worker Spark]
  W --> J[python -m airflow_jobs]
  J --> H[(MinIO via S3A)]
  J --> PG[(PostgreSQL il14)]
  T -->|boto3| H
```

La première pile `il14-airflow` séparait les processus Airflow et pilotait Spark par SSH interne. Elle réutilisait les services du poste. Le laboratoire `il14-lab` regroupe API, analyse des DAGs et scheduler dans `orchestrator`. Une socket locale partage les commandes avec Spark sans clé SSH, accès au moteur Docker ni VPS. Un PostgreSQL héberge deux bases distinctes. La pile `il14-proof` isole aussi les ports et les noms d'images pour éprouver un démarrage à vide.

## 3. Technologies et prérequis

| Technologie | Version relevée ou fixée | Fonction |
|---|---|---|
| Airflow | 3.1.0, Python 3.12.11 | Planification, état, tâches et API |
| Spark | PySpark 3.5.9, Python 3.11.18, OpenJDK 17.0.21.1 | Structured Streaming, SQL et MLlib |
| Hudi | 1.1.1, bundle Spark 3.5 / Scala 2.12 | Tables, upserts et chronologie |
| Kafka | Broker 3.9.1, client Java 3.4.1 | Journaux partitionnés |
| MinIO | RELEASE.2026-11-16T00-11-40Z | Stockage objet, image épinglée par digest |
| PostgreSQL | 15.20 lors du contrôle, image 15-alpine | Métadonnées et tables de consultation |
| Grafana | 11.2.2 | Visualisation et fraîcheur |
| Docker Engine et CLI | 29.9.1 | Conteneurs Linux |
| Docker Compose | 5.6.0 | Fusion des fichiers et prise en charge de `!override` |

Le poste d'essai offrait huit processeurs logiques et environ 7,69 Gio à Docker. Spark dispose de deux CPU et de 2 Gio, dont 1 Gio de mémoire pilote. Prévoir de la marge pour les téléchargements, les JVM et les volumes. Éviter de multiplier les piles sur une machine peu dotée. PowerShell 7, Git et Python 3 sont nécessaires pour les commandes proposées. Les versions de correctifs peuvent changer à la reconstruction des images non épinglées. Les outils de génération de données ont des dépendances supplémentaires au chapitre 14.

## 4. Installation et configuration Airflow

### 4.1 Première pile locale

1. Construire le runtime puis l'image Airflow. [Dockerfile.airflow](Dockerfile.airflow) installe les paquets de [requirements-airflow.txt](requirements-airflow.txt) sous contraintes Airflow, dont le provider SSH 4.1.4, boto3, requests, python-dotenv et PyArrow.
2. Configurer le fichier privé `airflow/.env` d'après [.env.example](.env.example). Cette variante suppose les services externes locaux et les cinq fichiers SSH détaillés dans le [README](README.md). L'entrypoint installe la clé et le fichier des hôtes connus avec des droits restreints.
3. [docker-compose.yml](docker-compose.yml) démarre PostgreSQL, applique `airflow db migrate`, crée les pools, puis lance les services. Le Triggerer gère les opérateurs différés de cette architecture. Les trois DAGs métier utilisent des tâches synchrones.
4. Le premier DAG `test_il14` enchaîne extraction, traitement et stockage via trois messages. Il contrôle le câblage. Le second, `test_spark`, lance une session Spark de test par SSH et affiche cinq valeurs. Ces démonstrations n'attestent pas la production de données métier.

```powershell
docker build -f airflow/Dockerfile.spark -t il14-spark:3.5.9 .
docker compose -f airflow/docker-compose.yml config -q
docker compose -f airflow/docker-compose.yml up -d --build
docker compose -f airflow/docker-compose.yml ps -a
```

### 4.2 Passage au laboratoire autonome

[prepare.py](local/prepare.py) crée une seule fois les valeurs aléatoires dans `.env.local` puis génère la copie Grafana sous `.validation`. Conserver le fichier privé avec les volumes. Une régénération de secrets sur une base existante pourrait empêcher la connexion. Ne jamais publier la sortie complète de `docker compose config`.

| Configuration | Usage |
|---|---|
| `LAB_DB`, `LAB_READ` | Administration PostgreSQL et lecture Grafana |
| `LAB_STORAGE` | MinIO, boto3 et S3A |
| `LAB_UI`, `LAB_JWT`, `LAB_ADMIN` | Compte admin Airflow, signature des échanges API et administration Grafana |
| `LAB_MODEL` | Sélection initiale du modèle dans le tableau local |
| `LAB_UNIFIED=true` | Un seul bucket pour Kafka et l'historique, fixtures désactivées |
| Variable Airflow `il14_sim_dataset` | Identifiant simulé obligatoire avant activation du ML planifié en laboratoire |

À la première initialisation, [init.sh](local/init.sh) crée la base de métadonnées `airflow` et le rôle de lecture dans `il14`. [boot.sh](local/boot.sh) initialise le bucket en mode unifié, migre les tables de métadonnées et affecte un slot à chacun des pools `il14_spark` et `il14_grafana_refresh`. Le gestionnaire d'authentification simple lit le fichier privé généré au démarrage. L'API sert aussi l'exécution des tâches. Le DAG Processor analyse les fichiers montés en lecture seule. Le scheduler distribue les tâches à LocalExecutor, parallélisme 2. Aucun Triggerer séparé ni objet Connection Airflow n'est nécessaire dans le laboratoire.

Compose crée le réseau du projet et les volumes `db`, `storage`, `socket`, `logs`, `grafana` et, avec le broker, `broker`. Les noms DNS internes restent stables. Les interfaces sont liées à 127.0.0.1. Les sondes interrogent PostgreSQL, Kafka, l'API Grafana, le fichier socket et le couple API/scheduler. MinIO est contrôlé par lecture S3. Une socket présente ne garantit pas à elle seule que Spark peut terminer un calcul.

## 5. Intégration Airflow et Spark

[Dockerfile.spark](Dockerfile.spark) assemble Java, PySpark, les connecteurs SQL Kafka et token 3.5.9, Commons Pool 2.11.1, Hudi, Hadoop AWS 3.3.4, AWS SDK bundle 1.12.262 et PostgreSQL JDBC 42.7.10. Le protocole S3A utilise le point d'accès interne de MinIO. JDBC sert aux publications des DataFrames et psycopg2 aux contrôles et transactions SQL.

1. [il14_lib.execute_spark](dags/il14_lib.py) envoie une liste JSON terminée par un saut de ligne à `/run/il14/spark.sock`.
2. [worker.py](local/worker.py) écoute sur le volume partagé avec des droits 0660. Il accepte une liste de chaînes et contrôle la première valeur dans une liste de commandes permises.
3. Le worker lance `python -m airflow_jobs` avec les arguments séparés, dans un groupe de processus dédié. [airflow_jobs.py](airflow_jobs.py) sélectionne le module ou la fonction de traitement.
4. Le worker renvoie le code de sortie et la fin de stdout. Le client lit le marqueur `IL14_RESULT=` pour les sorties structurées. Un code non nul remonte en exception Airflow. Les détails Spark restent accessibles dans les logs du service.

Le serveur traite une demande à la fois, y compris lorsque les deux pools sont sollicités. Le worker tue le groupe au-delà de 1 980 s, le client attend au plus 2 650 s et la tâche ordinaire dispose de 50 min. Les deux retries sont espacés de deux minutes, sauf attente LAMP (24 retries à une heure, timeout de trois minutes). Le callback écrit `IL14_FAILURE` avec le DAG, la tâche et le run. Aucun destinataire externe n'est configuré.

Les trois DAGs ont `catchup=False`, `max_active_runs=1` et démarrent suspendus. Les pools et le verrou du worker ne protègent pas les processus externes.

## 6. Trois DAGs et un service indépendant

Les DAGs horaire et ML résident dans [il14_workflows.py](dags/il14_workflows.py).
Le quotidien a son [propre fichier](dags/il14_daily_historical.py).

### 6.1 Silver hors Airflow

L’ancien DAG minute utilisait AvailableNow. Spark traitait les offsets disponibles
au démarrage puis terminait la requête. Le mode `--trigger continuous` de C
emploie `processingTime="10 seconds"` et attend la fin de la requête. Il s’agit
de micro-lots successifs. Le retard peut augmenter si un lot dure plus de dix
secondes. Le paramètre historique IL14_STREAM_MODE du Compose ne lance aucun service.
L’adaptateur refuse désormais les anciennes commandes stream.

[compose.streaming.yml](compose.streaming.yml) définit deux services autonomes
dans le projet il14-lab-streaming. Ils utilisent l’image Spark locale, sans
montage du socket de soumission Airflow. Chaque processus reçoit SIGTERM à
l’arrêt avec un délai de deux minutes. Docker redémarre les processus sortis
selon unless-stopped. Le réseau et le stockage proviennent du laboratoire
séparé. La [sonde en lecture seule](local/stream_status.py) compare les lots
validés et affiche les commits des quatre tables. Les noms fixes des conteneurs
ne protègent pas des processus lancés ailleurs sur les mêmes chemins.

Positions lit positions_vehicules. MBTA rapproche horaires_theoriques et
predictions_arrets. Le flux optionnel stops lit stop_events_v1 et exige
IL14_GTFS_URI ainsi que son checkpoint checkpoints/silver/stop_delays_v1.
Un seul writer par table et par checkpoint. Le [guide](GUIDE_LOCAL.md#silver-continu)
détaille la bascule et les vérifications.

### 6.2 il14_hourly

```mermaid
flowchart LR
  W[closed_window] --> G[gold_route_hours] --> V[verify_gold]
  V -->|résultats conformes| F[refresh_grafana]
  V -->|fenêtre vide| S[Publication ignorée]
```

Cron `10 * * * *` UTC. Le mode kafka est le défaut du laboratoire. La borne haute exclue est la date logique UTC arrondie à l'heure inférieure. La borne basse incluse se situe 24 heures avant. Un retry conserve les bornes. Une correction tardive entre les deux lectures Hudi peut invalider la comparaison. Rejouer alors agrégation et vérification ensemble. Exemple de l'échéance du 22 novembre à 01 h 10 UTC :

```bash
python -m spark.route_hours --from-hour 2026-11-21T01:00:00Z --to-hour 2026-11-22T01:00:00Z --stop-input mbta
```

Le job agrège les arrivées par ligne et heure. L'étape `verify-hourly` recalcule le résultat à partir de Silver, compare les valeurs hors date de calcul et exige des identifiants uniques. Les entrées absentes provoquent une erreur. Une fenêtre sans arrivée exploitable ignore le refresh. Le run de décembre à 14 h 10 a rencontré cette fenêtre vide. La publication complète a été mesurée sur novembre avec la ligne 66, une prédiction, −639 s (10 min 39 s d'avance) et une seule clé après deux commits.

### 6.3 il14_ml

```mermaid
flowchart LR
  R[resolve_model] --> C[check_dataset] --> T[train] --> E[evaluate] --> P[predict] --> F[refresh_grafana]
  R --> T
  R --> E
  R --> P
```

Cron `0 2 * * *` UTC. En manuel, `dataset_id` accepte `mbta-observed` ou `sim:<run-id>`. En laboratoire, les runs `scheduled__` exigent une variable `il14_sim_dataset` préfixée par `sim:`. Une valeur absente ou invalide bloque le traitement. Le DAG retire le préfixe pour former la version, puis ajoute la date logique UTC. Le contrôle du jeu précède l'entraînement. Le contrôle des métriques précède la prédiction du holdout sauvegardé.

```bash
python -m ml.train --source silver --dataset-id sim:il14-dec07-11 --model-version il14-dec07-11-20261213T020000Z
python -m ml.predict --model-version il14-dec07-11-20261213T020000Z
```

La version achevée peut être réutilisée. Le job planifié du 13 décembre à 02 h UTC a exécuté six tâches et produit 5 256 prédictions distinctes. Le chapitre 9 documente le découpage et les deux cohortes.

### 6.4 il14_daily_historical

```mermaid
flowchart TD
  D[resolve_service_date] --> W[wait_for_lamp] --> B[ingest_bronze]
  B --> S[spark_silver_observed] --> G[spark_gold_observed]
  G --> R[daily_report] --> F[refresh_grafana]
  B --> R
```

Cron `0 12 * * *` dans `America/New_York`. Midi local correspond à 16 h UTC en été et 17 h UTC en hiver. La tâche détermine la veille locale, sauf date ISO explicite `service_date` dans la configuration du run. La ligne `route_id` vaut 1 par défaut.

1. Le capteur Python recherche le manifest. À défaut, il interroge l'archive LAMP par HEAD. Une archive encore absente peut être réessayée.
2. [historical_pipeline.run_pipeline](../scripts/bronze/historical_pipeline.py) reçoit deux fois la même date. Il télécharge LAMP et les horaires GTFS de l'année au premier passage, vérifie schéma, date et couverture, puis conserve les références dans MinIO.
3. Les commandes internes `silver` et `gold` appellent respectivement `spark.observed_delays.run_batch` et `spark.observed_route_hours.refresh_hours`. Le rapprochement utilise les horaires théoriques. Les tolérances sont 60 secondes d'avance et 300 secondes de retard.
4. `report` contrôle la cohérence entre les totaux horaires et les passages rapprochés. Airflow ajoute les SHA-256 des sources, sérialise le JSON avec des clés triées et compare les octets relus depuis MinIO.
5. `observed-refresh` remplace transactionnellement le périmètre date et ligne des deux relations historiques. Le rejeu du 11 décembre a conservé le même rapport et les mêmes cardinalités.

## 7. Kafka

[compose.broker.yml](compose.broker.yml) crée un broker KRaft sans port publié. L'initialiseur attribue le volume à l'utilisateur Kafka. Le listener annoncé est `kafka:29092`, le contrôleur écoute sur 9093 et la création automatique des topics est désactivée. Le test utilise trois partitions, une réplique et sept jours de rétention. Cette topologie ne teste pas la haute disponibilité.

| Topic | Contrat | Charge du test | Résultat |
|---|---|---|---|
| positions_vehicules | [vehicle_position](../contracts/vehicle_position.schema.json) | Même événement deux fois, clé véhicule | Une position, dernier offset 1 |
| horaires_theoriques | [schedule](../contracts/schedule.schema.json) | Un horaire | Un horaire Silver |
| predictions_arrets | [prediction](../contracts/prediction.schema.json) | Une prédiction rapprochée | Un retard calculé |
| stop_events_v1 | [stop_event](../contracts/team/schemas/stop_event.schema.json) | Entrée prévue pour le simulateur | Le test ML a utilisé un fichier intermédiaire |

[kafka_seed.py](local/kafka_seed.py) vérifie le projet, le réseau et les ports avant de valider les exemples avec JSON Schema 2020-12 et les formats. Pour les positions, la partition 1 passe d'une borne de lecture 1 à 2. Les offsets de lecture désignent le prochain enregistrement. La sonde de reprise lève une exception après l'upsert du lot 0 et avant son commit Spark. La deuxième tentative réussit. Une défaillance logicielle à cette barrière a été observée, sans arrêt brutal du conteneur.

## 8. MinIO et Hudi

En mode séparé, `il14-test` contient l'historique, le ML et les fixtures. `il14-kafka-test` isole les streams réels. [kafka_store.py](local/kafka_store.py) y copie une fois les dépendances de restitution. Un tel instantané vieillit. Ne pas republier globalement depuis celui-ci après changement du modèle ou des dates historiques. Le mode unifié sur volumes neufs réserve `il14-test` à la chaîne commune. Les deux installations ont des serveurs de stockage distincts.

| Chemin relatif | Contenu et clé de contrôle |
|---|---|
| `bronze/lamp/`, `reference/gtfs/`, `bronze/manifests/` | Archives et références par journée ou version |
| `silver/vehicle_positions_v1` | Positions, event_id |
| `silver/mbta_schedules_v1`, `silver/mbta_predictions_v1` | État intermédiaire du rapprochement |
| `silver/mbta_stop_delays_v1` | Retards MBTA, record_id |
| `silver/stop_delays_v1` | Événements simulés, event_id puis dernière observation par stop_key pour ML |
| `silver/mbta_observed_stop_delays_v1` | Passages historiques, stop_key |
| `gold/route_hourly_v1`, `gold/mbta_observed_route_hourly_v1` | Agrégations, metric_id |
| `gold/delay_predictions_v1`, `models/delay_v1/<version>/` | Prédictions, pipeline et données de test |
| `reports/daily/service_date=YYYY-MM-DD/route_id=1/report.json` | Synthèse relue après écriture |
| `checkpoints/silver/vehicle_positions_v1`, `checkpoints/silver/mbta_live_v1` | Offsets et commits Spark indépendants. Les fixtures utilisent un préfixe supplémentaire. |

[Spark storage](../spark/storage.py) construit les URI S3A et utilise les paramètres du service Spark. Les clients Python utilisent le même stockage via boto3. Un snapshot représente la dernière version visible. La chronologie `.hoodie/timeline` peut s'allonger même si le nombre d'entités reste stable.

Le test [hudi_check.py](local/hudi_check.py) écrit deux lignes puis met à jour a. Il prend l'instant demandé du deuxième commit comme début de lecture incrémentale et conserve les métadonnées de commit.

```python
snapshot = read_hudi_snapshot(spark, uri)
changes = (spark.read.format("hudi")
           .option("hoodie.datasource.query.type", "incremental")
           .option("hoodie.datasource.read.begin.instanttime", start)
           .option("hoodie.enable.data.skipping", "false").load(uri))
```

Le snapshot contient a=2 et b=1. L'incrément contient seulement a=2. Une sonde antérieure a été relue depuis une autre session après redémarrage du worker.

## 9. MLlib

[ml/train.py](../ml/train.py) conserve la version la plus récente par arrêt pour un même dataset simulé. [ml/common.py](../ml/common.py) contrôle au moins cinq dates actives et réserve les dernières au test après une coupure à la partie entière de 80 % des jours. La ligne, le rang de l'arrêt, l'heure et le jour local théoriques alimentent le modèle. La ligne passe par indexation et encodage indicateur. Un assembleur construit les vecteurs. La forêt compte 64 arbres de profondeur maximale 8, graine 42.

L'erreur absolue moyenne est la moyenne des écarts absolus entre retard calculé et retard prédit, en secondes. La baseline prédit un retard nul. Le contrôle exige des métriques finies et des dates disjointes. Une amélioration n'est pas un prérequis technique de publication.

| Cohorte | Entraînement | Test | MAE modèle | MAE baseline |
|---|---:|---:|---:|---:|
| mbta-observed, 16–20 novembre | 7 476 | 1 794 | 303,73 | 343,24 |
| sim:il14-dec07-11, 7–11 décembre | 20 640 | 5 256 | 136,46 | 171,19 |

Le simulateur utilise la ligne 1, la graine 14 et quatre jours à 5 160 événements avant le 11 décembre. Les 25 896 événements passent le contrat de schéma et le rapprochement de C. Le modèle de décembre a 28 objets et un statut complete. La différence de 34,73 s face à la baseline concerne un seul jour de simulation. Les deux résultats ne mesurent pas la même population.

## 10. Grafana

[datasource.yml](local/datasource.yml) provisionne `il14-postgres` sur `db:5432/il14`, rôle `il14_reader`. La copie locale, UID `il14-local`, ajoute un sélecteur de version au [dashboard collectif](../grafana/dashboards/il14.json). La lecture anonyme est réservée à la boucle locale. Les tuiles de carte peuvent demander un accès réseau.

Les trois tâches de publication utilisent le pool commun à un slot puis [il14_reporting.refresh](il14_reporting.py). Dans le laboratoire séparé, le job horaire valide et publie en transaction les heures et les dernières positions du bucket Kafka sans remplacer les relations ML et historiques. Ailleurs, le job horaire contrôle les sources avant d'appeler le [refresh de D](../grafana/refresh_serving.py). L'historique limite la transaction à la ligne et au jour. Le ML local remplace seulement les lignes de la version demandée dans les relations de prédiction et d'évaluation. Les 1 794 prédictions observées et 5 256 simulées coexistent.

La recette de novembre a affiché à Boston un marqueur, 9 270 passages, 106 s de retard moyen et 45,3 % de ponctualité. Sélectionner les dates voulues pour comparer les périodes. Le panneau de fraîcheur signale ALERT sur une position périmée et NO DATA pour une source d'estimations absente. Les alertes visuelles et le callback Airflow n'impliquent aucun envoi de notification.

## 11. Organisation des fichiers

Arborescence publiée, hors fichiers privés et dossiers générés. Le [manifeste](PARTAGE.md) détaille les chemins à l'unité.

```text
airflow/
├── .env.example   .gitattributes   .gitignore
├── Dockerfile.airflow              Dockerfile.airflow.dockerignore
├── Dockerfile.spark                Dockerfile.spark.dockerignore
├── Dockerfile.spark-ssh            Dockerfile.spark-ssh.dockerignore
├── airflow-entrypoint.sh   spark-entrypoint.sh   requirements-airflow.txt
├── docker-compose.yml   compose.serving.local.yml   compose.vps.yml
├── compose.local.yml    compose.broker.yml          compose.repro.yml
├── airflow_jobs.py   il14_reporting.py
├── dags/
│   ├── .gitkeep   test_il14.py   test_spark.py
│   └── il14_lib.py   il14_workflows.py   il14_daily_historical.py
├── local/
│   ├── boot.sh   init.sh   worker.py   targets.py   datasource.yml
│   ├── prepare.py   load_data.py   seed.py   put_fixture.py   fixture.py
│   ├── kafka_store.py   kafka_seed.py   sim_events.py   sim_silver.py
│   └── rehearse.py   check_grafana.py   hudi_check.py
├── tests/
│   ├── test_il14.py   check_airflow.py   check_runtime.py
│   └── lab_contracts.py   calendar_probe.py   timeout_probe.py
└── README.md   GUIDE_LOCAL.md   PARTAGE.md   DOCUMENTATION_TECHNIQUE.md
    VALIDATION_LOCALE.md   VALIDATION_LAB.md
```

| Ensemble | Fonction et dépendances |
|---|---|
| .env.example, .gitattributes, .gitignore | Modèle privé de la pile historique, scripts LF sous Windows, exclusions des secrets et résultats. |
| Dockerfile.airflow, requirements-airflow.txt, airflow-entrypoint.sh | Image et provider SSH, installation des clés de la première pile. Le laboratoire remplace l'entrypoint. |
| Dockerfile.spark, Dockerfile.spark-ssh, spark-entrypoint.sh | Image de calcul commune, extension SSH et initialisation des clés de la variante historique. Les trois .dockerignore réduisent les contextes de build. |
| docker-compose.yml, compose.serving.local.yml, compose.vps.yml | Première architecture, reconnexion à un volume PostgreSQL existant et surcharge de déploiement optionnelle. Aucun VPS requis ni utilisé. |
| compose.local.yml, compose.broker.yml, compose.repro.yml | Pile autonome, Kafka privé, puis isolation des ports et images du test de reproduction. |
| dags/ | Les deux démonstrations, les trois DAGs métier et il14_lib pour le calendrier, les callbacks et le transport. |
| airflow_jobs.py, il14_reporting.py | Routage vers Spark et MLlib, vérification Gold, calcul des indicateurs et transactions applicatives. |
| local/boot.sh, init.sh, worker.py, targets.py, datasource.yml | Démarrage Airflow, bases et droits, exécution série, contrôle des destinations et datasource. |
| local/prepare.py, load_data.py, seed.py | Création des réglages et du dashboard, transfert privé des paramètres puis copie facultative des anciennes archives via boto3. |
| local/put_fixture.py, fixture.py, rehearse.py | Entrées de test, injection de panne et création de copies de DAG sous .validation/dags. |
| local/kafka_store.py, kafka_seed.py | Instantané de test de restitution et publication JSON restreinte au broker du labo. |
| local/sim_events.py, sim_silver.py | Génération déterministe sous contrôle d'empreintes puis traitement des événements par les modules de C et contrôle du split de D. |
| local/check_grafana.py, hudi_check.py | Interrogation de la datasource et vérification des écritures sur S3A. |
| tests/test_il14.py, check_airflow.py, check_runtime.py | Tests hors ligne, graphe Airflow et appels CLI simulés dans la première pile. |
| tests/lab_contracts.py, calendar_probe.py, timeout_probe.py | Contrats des DAGs du labo, dates bornées et erreur volontaire. |
| README, GUIDE_LOCAL, PARTAGE et rapports | Démarrage, reproduction, manifeste et preuves de la première pile puis du labo. |

Deux dépendances de B sont livrées sans modification de leur contenu métier. [historical_pipeline.py](../scripts/bronze/historical_pipeline.py) dépend de PyArrow et des clients communs montés dans Airflow. [historical_targets.py](../scripts/common/historical_targets.py) est copié par le Dockerfile Spark et protège les destinations historiques. Les images doivent être construites depuis la racine appropriée définie par Compose.

<a id="recette"></a>
## 12. Archives de validation avant le retrait du DAG minute

Ces mesures concernent l’ancienne architecture et ne prouvent pas le fonctionnement continu.

Les commandes ci-dessous identifient les essais de décembre. Pour un nouveau démarrage, utiliser le chapitre 14. Les résultats historiques proviennent de [la première pile](VALIDATION_LOCALE.md) et du [laboratoire](VALIDATION_LAB.md). Les copies `@once`, les mocks et les sondes de calendrier ont une portée limitée. Les tâches avec écriture exigent un environnement d'essai et l'absence d'autre writer. Les dates d'un run déjà enregistré doivent être adaptées lors d'un nouveau test.

### 12.1 Registre des essais

| Commande ou procédure | Attendu | Observation et preuve |
|---|---|---|
| `python -B -m unittest discover -s airflow/tests -v` | Fenêtre UTC, identité au retry, dataset invalide, métriques et rapport pondéré | 5/5, sortie unittest lors du contrôle avant publication |
| `Get-Content -Raw airflow/tests/check_airflow.py \| docker exec -i il14-airflow-airflow-scheduler-1 python -B -` | Dépendances, pools et propagation SSH simulée | Contrats OK dans la pile historique |
| `Get-Content -Raw airflow/tests/check_runtime.py \| docker exec -i il14-airflow-spark-runtime-1 python -B -` | Arguments CLI et refus du mode continu | OK avec mocks. Sur le Spark du labo, assertion finale incompatible avec le nom db |
| `Get-Content -Raw airflow/tests/lab_contracts.py \| docker exec -i il14-lab-orchestrator-1 python -B -` | Horaires, été/hiver, routage, retries et timeout | LAB CONTRACTS OK, 2/4/6/7 tâches |
| `docker exec il14-lab-orchestrator-1 airflow dags list-import-errors` | Aucune erreur | No data found, confirmé dans import_error |
| Ancienne copie Silver sur fichiers | Relire les fichiers et reprendre après panne | once_silver et once_hourly réussis, lots positions 0 et 1 |
| Ancienne copie Silver sur Kafka | Trois messages consommés, panne après écriture, retry | Deux tentatives positions, succès MBTA, checkpoints dans il14-kafka-test |
| `python -B airflow/local/kafka_seed.py --publish --position-only` puis ancien rejeu borné | Avancer sans doubler la clé | Borne 1 → 2, une position après trois commits |
| `python -B airflow/local/rehearse.py kafka_hourly` puis Gold manuel | Comparaison Silver et publication idempotente | Deux commits, une clé, ligne 66 à 19 h UTC le 21 novembre |
| `docker exec il14-lab-spark-1 python -B /app/local/hudi_check.py --kafka` | Snapshot, incrément et unicité métier | Code 0, probe_0b5d5533d6. Sonde précédente probe_583d54837a relue après redémarrage |
| `python -B airflow/local/rehearse.py daily` et `ml` | Exécution automatique des copies bornées | once_daily et once_ml réussis sur les entrées de novembre lors de la première campagne. Depuis, le ML planifié local exige la variable simulateur |
| `Copy-Item airflow/tests/calendar_probe.py airflow/.validation/dags/` | Deux dates logiques précises, sans traitement métier | Sondes calendar_* réussies. Code ensuite isolé pour éviter la double découverte |
| `Copy-Item airflow/tests/timeout_probe.py airflow/.validation/dags/` | Échec terminal observable | once_timeout_probe failed, AirflowTaskTimeout après environ 3 s et IL14_FAILURE dans les logs |
| `airflow dags unpause` puis `pause` du chapitre 14 | Scheduler sur les originaux | Table dag_run, quatre échéances détaillées ci-après |
| Quotidien manuel du chapitre 14 après le run scheduled | Rejouer le 11 décembre | 7/7 deux fois, SHA-256 identiques, 1 887 stop_key et 23 metric_id distincts |
| `python -B airflow/local/sim_events.py` et `sim_silver.py` du guide | Cinq jours valides | Procédure empaquetée de la génération locale et du contrôle Spark. 25 896 événements acceptés, dates et empreinte consignées dans VALIDATION_LAB |
| `python -B airflow/local/check_grafana.py` | SQL des panneaux de novembre | 16 réponses sans erreur lors de la campagne de novembre. Panneaux 1, 2, 4, 7, 11, 13, 15 ouverts dans Edge |
| `python -B airflow/local/check_grafana.py --sim-model il14-dec07-11-20261213T020000Z` | Version simulée dans la datasource | Panneaux 4, 6, 12, 14 avec 23, 23, 1 et 1 lignes, MAE arrondies 136,5 et 171,2 |
| `git clone --local --no-hardlinks --single-branch --branch feat/student-b-airflow . airflow/.validation/clone13` puis lot candidat et Compose du guide | Installation sur base vierge | Base ab26cec complétée par 53 fichiers et 2 dépendances, six volumes distincts, contrôle pip, SQL, socket et imports. Documentation finale ajoutée ensuite |

Pour les essais de panne et les copies, utiliser uniquement un laboratoire séparé configuré selon [GUIDE_LOCAL.md](GUIDE_LOCAL.md). Les copies générées sont actives dès leur découverte. Les suspendre après l'essai.

### 12.2 Vingt critères de recette locale

Chaque ligne vaut cinq points. Les quatre dates automatiques sont des dates logiques UTC de 2026.

| Nº | Critère validé | Preuve |
|---:|---|---|
| 1 | Services et imports | API 3.1.0 et zéro erreur |
| 2 | Communication et sérialisation | Socket et jobs série |
| 3 | Isolation et persistance | Réseaux et volumes par projet, relecture Hudi |
| 4 | Reproduction locale indépendante | Clone local complété et pile il14-proof |
| 5 | Kafka | Trois topics lus par Spark |
| 6 | Rapprochement Silver | Une prédiction et un horaire appariés |
| 7 | Reprise et déduplication | Panne injectée et offset final 1 |
| 8 | Cron Silver | 13/12 14 h 59, success |
| 9 | Fenêtre Gold et contrôle | 24 heures closes et comparaison avec Silver |
| 10 | Rejeu et publication Gold | Une ligne après deux commits |
| 11 | Cron Gold | 13/12 14 h 10, success avec publication ignorée sur fenêtre vide |
| 12 | Évaluation et prédictions ML | Métriques et clés vérifiées en SQL |
| 13 | Réemploi d'un modèle | 21 objets observés, empreinte d'inventaire conservée |
| 14 | Cron ML sur simulateur | 13/12 02 h, 6/6, démarrage effectif à 15 h 39 après levée de pause |
| 15 | Lecture historique GTFS et LAMP | Cinq manifests de novembre |
| 16 | Rapport reproductible | Même SHA-256 après rejeu |
| 17 | Cron quotidien et archive neuve | 12/12 17 h, lancement le 13/12 à 15 h 32 après levée de pause, 7/7 |
| 18 | SQL et pool commun | Un slot et trois tâches de publication |
| 19 | Affichage Grafana | Carte, indicateurs, séries ML et fraîcheur |
| 20 | Propagation des erreurs | Échec volontaire tracé et callback |

Calcul par domaine — (4 + 4 + 3 + 3 + 3 + 2 + 1) / 20 = 100 %. Vérification indépendante — 85 % + 3 × 5 % = 100 %. La note décrit cette recette locale. Elle ne mesure ni la ponctualité sur plusieurs cycles ni la livraison collective.

## 13. Problèmes rencontrés et solutions

| Symptôme | Cause ou limite identifiée | Réponse et vérification |
|---|---|---|
| Fichiers manquants dans un clone | Pipeline historique et contrôles de cibles non suivis | Inclure explicitement les deux modules. Vérifier les imports et la construction Spark |
| Communication difficile sur un nouveau poste | Variante initiale liée aux clés SSH et services hôtes | Transport Unix et DNS Compose. Vérifier les retours de jobs réels |
| Broker sans accès à son volume | Propriétaire inadapté à Kafka | broker-init donne les droits à 1000:1000. Exit 0 puis broker healthy |
| Découverte des DAGs sous plusieurs chemins | La sonde importait les objets métier | Isoler les calendriers et contrôler fileloc et import_error |
| Test runtime en échec dans la nouvelle pile | Il attend il14-serving-test alors que le laboratoire utilise db | Exécuter le test historique dans son conteneur et contrôler le laboratoire avec lab_contracts et une requête SQL |
| Reprise entre upsert et checkpoint | Écriture Hudi déjà visible lors de la seconde tentative | Clés stables et offsets persistants. Contrôler le nombre de clés distinctes |
| Incrément vide lors des premiers essais | Combinaison initiale de borne et d'options de lecture insuffisante | Relire les métadonnées, désactiver le data skipping et tester la seconde écriture isolément. Une seule clé modifiée |
| Messages Spark de libération de blocs broadcast | Observés en fin de fenêtre vide, cause exacte non établie | Vérifier le code 0 et le skip de publication. Surveiller avec C sous charge |
| Risque de modèle différent au retry | Version dépendante de la date ou du jeu | Dériver du run logique, vérifier metadata.json et réutiliser le holdout |
| Tableau filtré sur une autre version | Filtre ML fixe chez D | Sélecteur dans la copie et contrôle des quatre requêtes ML |
| Données potentiellement périmées entre buckets | L'instantané séparé ne se synchronise pas seul | Utiliser le mode unifié à neuf et refuser de vider une relation alimentée si la source attendue manque |

<a id="installation"></a>
## 14. Guide de reproduction sur un autre poste

### 14.1 Cloner et préparer

Sur un poste disposant de Docker Desktop en mode conteneurs Linux, ouvrir PowerShell 7. Le parcours principal suppose que le nom de projet il14-lab et les ports indiqués sont libres. Ne pas convertir un ancien labo séparé en modifiant sa configuration sur place.

```powershell
git clone --branch feat/student-b-airflow https://github.com/hassanibnahmad/BigData_project_IL14.git IL14-airflow
Set-Location IL14-airflow
git status -sb
git rev-parse HEAD
docker version
docker compose version
python -B airflow/local/prepare.py
if (!(Select-String -Path airflow/.env.local -Pattern '^LAB_UNIFIED=' -Quiet)) {
    Add-Content -Path airflow/.env.local -Value 'LAB_UNIFIED=true' -Encoding ascii
}
$lab = @('compose','-p','il14-lab','--env-file','airflow/.env.local','-f','airflow/compose.local.yml','-f','airflow/compose.broker.yml')
docker @lab config -q
docker @lab up -d --build
docker @lab ps -a
```

Attendre les sondes et la fin de la migration avant les commandes Airflow. Le premier accès à l'API peut échouer pendant l'initialisation. Pour démarrer une pile indépendante avec d'autres ports, utiliser le [profil de reproduction](GUIDE_LOCAL.md) et son fichier Compose supplémentaire.

| Interface locale | Accès |
|---|---|
| [Airflow](http://127.0.0.1:18080) | Compte admin et valeur privée LAB_UI |
| [MinIO](http://127.0.0.1:19001) | Compte il14local et valeur LAB_STORAGE. API S3 sur le port 19000 |
| [Grafana](http://127.0.0.1:13000/d/il14-local) | Lecture locale ou admin avec LAB_ADMIN |

Lire les valeurs uniquement dans le fichier privé du poste. Ne pas joindre le fichier aux tickets, aux rapports ou au dépôt.

### 14.2 Contrôler l'installation et charger les exemples

```powershell
docker @lab exec -T orchestrator airflow dags list-import-errors
docker @lab exec -T orchestrator airflow dags list
docker @lab exec -T orchestrator airflow pools list
docker @lab exec -T orchestrator python -m pip check
docker @lab exec -T spark python -m pip check
python -B -m unittest discover -s airflow/tests -v
Get-Content -Raw airflow/tests/lab_contracts.py | docker exec -i il14-lab-orchestrator-1 python -B -
```

Sur un **nouveau** laboratoire, les tables métier sont initialement absentes. Les panneaux ne deviennent exploitables qu'après alimentation. Le producteur de test nécessite Python avec jsonschema et le contrôle des formats. L'environnement Python suivant est facultatif pour les services et utile pour les scripts hôtes.

```powershell
python -m venv airflow/.validation/venv
$py = '.\airflow\.validation\venv\Scripts\python.exe'
& $py -m pip install 'jsonschema[format]>=4.23,<5' python-dotenv tzdata
foreach ($topic in 'positions_vehicules','horaires_theoriques','predictions_arrets') {
    docker @lab exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic $topic --partitions 3 --replication-factor 1 --config retention.ms=604800000
}
& $py -B airflow/local/kafka_seed.py --publish
```

Le producteur vérifie le nom et le réseau de il14-lab. Il refusera à juste titre les autres projets. Ne pas contourner ce contrôle pour utiliser le broker partagé.

### 14.3 Exécuter manuellement

Pour Gold, suivre d’abord le [guide du continu](GUIDE_LOCAL.md#silver-continu) et vérifier les commits Silver.

Exécuter les commandes une à une, uniquement sur des données de test. Les exemples CLI utilisent des dates logiques distinctes par DAG. Si l'une existe déjà, choisir une date comparable dans la même fenêtre. Le téléchargement initial LAMP et GTFS exige Internet.

```powershell
docker @lab exec -T orchestrator airflow dags test il14_hourly 2026-11-22T01:10:00Z
docker @lab exec -T orchestrator airflow dags test il14_daily_historical 2026-12-12T17:01:00Z
```

Ne pas exécuter sim_silver.py en présence d’un writer stops sur la même table. Pour reproduire le ML, disposer du [ZIP GTFS](https://cdn.mbta.com/MBTA_GTFS.zip) dont le SHA-256 est consigné dans [VALIDATION_LAB.md](VALIDATION_LAB.md). L'URL courante change. Placer si nécessaire la copie archivée dans `airflow/.validation/sim13/MBTA_GTFS.zip`. Le script attend également l'objet Git 9fa6e81 contenant le générateur. Vérifier sa présence avant la préparation. Si le ZIP ou le générateur manque, demander à A le snapshot signé par son empreinte, le run, la graine, la ligne et les cinq dates ou la livraison Silver correspondante. Ne pas réutiliser cet identifiant pour une autre entrée.

```powershell
git cat-file -e 9fa6e81:simulator/replay.py
& $py -B airflow/local/sim_events.py
docker cp airflow/.validation/sim13 il14-lab-spark-1:/tmp/il14sim13
docker @lab exec -T spark python -B /app/local/sim_silver.py file:///tmp/il14sim13 sim:il14-dec07-11
docker @lab exec -T orchestrator airflow dags test -c '{"dataset_id":"sim:il14-dec07-11"}' il14_ml 2026-12-13T02:00:00Z
python -B airflow/local/check_grafana.py --sim-model il14-dec07-11-20261213T020000Z
```

La préparation directe du dataset contourne la file du worker. La lancer uniquement sans autre job Spark. S'arrêter à la première erreur et vérifier les cinq dates avant ML. Pour les tests sur observations uniquement, les commandes et prérequis figurent dans le [guide](GUIDE_LOCAL.md).

### 14.4 Activer, observer, suspendre et arrêter

Activer un seul DAG à la fois lors d'une démonstration. Choisir son nom dans la liste. Le calendrier reprend une échéance admissible qui peut déjà être passée. Pour ML, affecter d'abord la variable ci-dessous après validation de Silver.

```powershell
docker @lab exec -T orchestrator airflow variables set il14_sim_dataset sim:il14-dec07-11
$dag = 'il14_ml'  # ou il14_hourly, il14_daily_historical
docker @lab exec -T orchestrator airflow dags unpause $dag
docker @lab exec -T orchestrator airflow dags list-runs $dag
docker @lab logs --tail 60 spark
docker @lab exec -T db psql -U postgres -d airflow -c "select dag_id,run_type,logical_date,start_date,state from dag_run order by start_date desc limit 12"
docker @lab exec -T db psql -U postgres -d il14 -c "select model_version,count(*),count(distinct prediction_id) from il14_delay_predictions group by 1"
```

Après l'essai, suspendre les planifications. Vérifier qu'aucune tâche ne reste active avant d'arrêter les services. En présence d'un run incomplet, examiner son état dans Airflow et le laisser finir avant l'arrêt.

```powershell
docker @lab exec -T orchestrator airflow dags pause --treat-dag-id-as-regex -y '^il14_'
docker @lab exec -T db psql -U postgres -d airflow -c "select dag_id,state from dag_run where state in ('running','queued')"
docker @lab stop
# Pour retrouver les mêmes volumes et secrets lors de la prochaine séance
docker @lab start
```

## 15. Conclusion et perspectives

B a relié les objectifs pédagogiques à trois DAGs contrôlables. Le laboratoire mesure les sorties des jobs, la persistance, le comportement en échec et la restitution. Il permet de rejouer une journée historique, d'inspecter les commits et de comparer un modèle à sa baseline.

La recette couvre des données bornées sur un hôte local. La reproduction depuis une branche GitHub publiée doit être distinguée de la preuve initiale sur copie locale. Une reconstruction sans cache, un contrôle de longue durée aux heures prévues et une panne complète de l'hôte restent des essais utiles.

Pour la démonstration collective, A doit stabiliser la livraison du simulateur et du snapshot GTFS, B coordonner la bascule vers un stockage commun, C vérifier le runtime et les performances sur la version Spark retenue, D reporter le sélecteur de modèle dans le dashboard partagé. Tester ensuite le démarrage commun de tous les services, la fraîcheur, le passage de minuit et les notifications externes sur des destinations approuvées.
