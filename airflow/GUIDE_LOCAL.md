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
utilisé par le scheduler et le worker. Un seul traitement batch à la fois, délai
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
```

Sur un nouvel environnement, créer le bucket il14-test dans le MinIO du labo
si le chargeur n'est pas utilisé. Prévoir une référence GTFS et les fichiers
LAMP avant un test hors ligne. Le DAG quotidien normal peut télécharger les
archives absentes. Le chargeur refuse un bucket existant sauf avec `--resume`
après copie interrompue, avant toute écriture métier. Les identifiants de
la source ne sont pas enregistrés dans le conteneur de destination.

Dans le laboratoire séparé, `input_mode=fixture` sélectionne des snapshots
de test déjà présents dans il14-test. Le DAG horaire ne crée aucune fixture.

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

## Silver continu

Utiliser le réseau il14-lab et le broker interne kafka:29092. Les producteurs
et Bronze sont des services indépendants. Vérifier séparément leur activité.
Le service spark du Compose est un worker batch. Son état healthy prouve
uniquement la présence du socket.

1. Contrôler les anciens runs, les copies @once, les processus Spark et les
   autres piles qui pourraient viser le même MinIO. Un DAG suspendu peut
   conserver un run actif. Dans ce cas, attendre sa clôture avant la bascule.
   Sortir les anciennes copies Silver du répertoire de découverte ou renommer
   leur extension en .disabled. Conserver les logs, les volumes et les offsets.
2. Vérifier que le laboratoire fonctionne en mode séparé. Le projet
   `il14-lab-streaming` rejoint le réseau existant `il14-lab_default`.
   Il utilise exclusivement `il14-kafka-test` dans MinIO, comme Gold horaire.
   Vérifier les droits et les checkpoints avant le premier lancement.
   Ne pas utiliser ce fichier Compose pour un laboratoire unifié ou pour il14-proof.
3. Prévoir deux JVM supplémentaires (limite de 2 Gio chacune) en plus du worker
   batch. Les noms de conteneurs fixes empêchent une mise à l’échelle accidentelle
   sur le moteur local. Ne jamais lancer une seconde copie via `docker run`.

### Redémarrage du laboratoire existant

Depuis la racine du dépôt avec Docker Desktop Linux et le fichier privé d’origine.
La pile batch possède déjà l’image `il14-spark:3.5.9`. La reconstruire via le
service spark du laboratoire si elle manque. Le démarrage ne crée pas de topics
et ne lance ni les producteurs ni Bronze.

```powershell
$lab = @('compose','--env-file','airflow/.env.local','-f','airflow/compose.local.yml','-f','airflow/compose.broker.yml')
$live = @('compose','--env-file','airflow/.env.local','-f','airflow/compose.streaming.yml')
docker @lab up -d --wait
docker @lab exec -T orchestrator airflow dags list-import-errors
docker @lab exec -T orchestrator airflow dags list --local
docker @lab exec -T db psql -U postgres -d airflow -c "SELECT dag_id,run_id,state FROM dag_run WHERE state IN ('running','queued')"
docker @lab exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092
docker ps
docker @live config -q
# Continuer uniquement si aucun autre writer ne cible ces tables.
docker @live up -d
docker @live ps
docker @live logs --tail 30
docker @lab exec -T orchestrator python -B /opt/local/stream_status.py
```

Relancer la dernière commande après de nouveaux messages. Elle lit les deux
derniers lots validés, la somme des offsets par topic et les derniers commits
Hudi. Elle suppose que les quatre tables ont déjà reçu des données. Un offset
réservé sans fichier commits correspondant ne constitue pas un succès. Les
identifiants de requêtes doivent rester stables après redémarrage. Les horaires
peuvent rester inchangés en l’absence de nouvelle publication GTFS.

Docker applique `unless-stopped`. Après un arrêt manuel, utiliser `up -d`.
Pour redémarrer un seul flux, par exemple après un lot terminé, exécuter
`docker @live restart positions` ou `docker @live restart mbta`. Vérifier
la reprise avant de redémarrer l’autre. Un arrêt en cours de micro-lot peut
produire des erreurs Spark de fermeture. Vérifier que le prochain lot est
validé, que les commits Hudi avancent et que les clés restent uniques.
Pour arrêter le projet, exécuter `docker @live stop` puis `docker @lab stop`.
Conserver les volumes, le réseau et les checkpoints. Une politique de
redémarrage ne détecte pas à elle seule un flux bloqué.

Le CLI sans --local peut afficher des versions historiques. Vérifier is_stale
dans la table dag. Ne pas activer --publish-positions en même temps que la
publication horaire des positions. Vérifier Gold sur une fenêtre avec des
arrivées appariées dans les 24 heures closes.

Pour ML planifié, suivre le protocole simulateur ci-dessous.
Pour un test manuel sur observations, charger cinq jours avec le DAG quotidien.
Sélectionner la version et l'intervalle dans la copie Grafana.
Les données de novembre et le contenu des volumes ne sont pas distribués avec Git.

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

Ne jamais lancer sim_silver.py si un flux stops écrit dans la même table.
Si Silver contient déjà le dataset, vérifier les dates via le contrôle Spark avec une version de contrôle inédite, sans régénérer les entrées. Attendre que le worker soit libre.

```powershell
docker @lab exec -T spark python -B -m airflow_jobs gate sim:il14-dec07-11 il14-dec07-11-check-20261215
```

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
docker @lab exec -T orchestrator airflow dags test -c '{"input_mode":"fixture"}' il14_hourly 2026-11-22T01:10:00Z
docker @lab exec -T orchestrator airflow dags test -c '{"dataset_id":"mbta-observed"}' il14_ml 2026-12-12T02:00:00Z
docker @lab exec -T orchestrator airflow dags test -c '{"service_date":"2026-11-16","route_id":"1"}' il14_daily_historical 2026-11-17T17:00:00Z
```

Pour tester le scheduler sur un laboratoire initialisé, créer une copie à la
fois et attendre son succès avant la suivante. Chaque copie a sa propre date
logique et une seule échéance @once. Les copies ne sont pas versionnées.
Les DAGs métier gardent leurs crons et leur état suspendu.

```powershell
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
bouton de pause du DAG choisi dans Airflow après accord. Les micro-lots peuvent durer plus que leur intervalle cible.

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
