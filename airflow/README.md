# Orchestration locale IL14

[Documentation technique complète](DOCUMENTATION_TECHNIQUE.md) · [Installation depuis GitHub](DOCUMENTATION_TECHNIQUE.md#installation)

**Pour un démarrage local sans SSH, suivre [le guide du laboratoire](GUIDE_LOCAL.md).**
La pile isolée utilise les ports 18080, 13000 et 19001. La variante historique
ci-dessous conserve la compatibilité avec le poste existant sur le port 8080.
Consulter [les résultats du laboratoire](VALIDATION_LAB.md) pour les tests du scheduler.
Ne jamais connecter les deux environnements au même bucket en écriture.

Les quatre DAGs métier sont livrés en pause. Airflow 3.1 utilise LocalExecutor.
Dans le laboratoire, le runtime Spark exécute localement les traitements et est
accessible par socket Unix. Sur le VPS, les tâches SSH lancent les modules Spark
existants depuis `spark-runtime`; ce runtime soumet les traitements batch au
cluster standalone HA grâce à `IL14_SPARK_MASTER`. Le driver annonce l'IP Tailscale
du VPS sur des ports dédiés et chaque batch est limité à un cœur. Le scheduler
peut exécuter un run de chaque DAG à la fois.
Le rattrapage automatique est désactivé, y compris pour l'historique. Rejouer les
journées manquantes explicitement.

| DAG | Échéance | Entrées et sortie |
| --- | --- | --- |
| il14_daily_historical | Midi à Boston | LAMP et horaires GTFS de la veille, Silver et Gold observés, rapport JSON et PostgreSQL |
| il14_silver | Chaque minute UTC | Positions puis horaires et prédictions MBTA dans Hudi, en mode available-now |
| il14_hourly | Minute 10 UTC | Les 24 heures UTC closes avant l'échéance, contrôle Gold puis refresh commun |
| il14_ml | 02 h UTC | Au moins 5 jours de service, entraînement MLlib, contrôle MAE, prédictions et publication |

En production, `compose.vps.yml` désactive l'exécution des streams Airflow.
Les services Spark continus restent propriétaires des tables Silver; laisser
`il14_silver` en pause. Les ports driver du runtime batch (17179, 17180 et 18083)
sont séparés de ceux du stream live (17079, 17080 et 18082).

## Exécution des quatre DAGs

- **Silver** traite positions puis mbta. Chaque appel lance `spark.stream --source <source> --trigger available-now`. Les offsets sont propres à chaque checkpoint. Le mode stops est facultatif. Ne pas activer en présence d'un stream concurrent.
- **Horaire** calcule la fenêtre depuis la date logique, exécute `spark.route_hours --from-hour <début> --to-hour <fin> --stop-input mbta`, compare les données Gold au recalcul Silver et ne publie qu'après validation.
- **ML** résout la version, contrôle les jours disponibles, appelle `ml.train`, lit les métriques, lance `ml.predict` sur le holdout puis publie. Le paramètre dataset_id distingue les observations des simulations. Garder le DAG suspendu jusqu'à validation de l'historique demandé par D.
- **Quotidien** détermine la date, attend LAMP ou retrouve le manifest, appelle le pipeline Bronze existant, lance Silver puis Gold observés et produit le rapport avant publication. Les paramètres service_date et route_id permettent un rejeu explicite.

Le chemin commun est DAG → il14_lib.execute_spark → worker local → airflow_jobs → modules de C et D.
Les trois publications passent par il14_reporting.refresh. Deux retries à 2 minutes, sauf positions à 30 secondes et attente LAMP à 24 retries espacés d'une heure. Limite par tâche de 50 minutes, 3 minutes pour l'attente LAMP. Les erreurs remontent à Airflow et le callback écrit IL14_FAILURE dans les logs. Aucun envoi externe.
Voir [le périmètre Git](PARTAGE.md) avant diffusion.

## Variante historique avec SSH interne

Les commandes ci-dessous supposent un terminal PowerShell à la racine du dépôt et
un environnement de test local. Ne jamais mettre de secrets dans Git. Utiliser
`airflow/.env.example` comme référence pour `airflow/.env`. Le fichier existant
doit correspondre aux volumes déjà initialisés. Les cinq fichiers SSH attendus
sont déclarés sous `secrets` dans le Compose. Protéger leur répertoire hors Git.

- MinIO doit exposer le bucket `il14-test` via `host.docker.internal:9000`.
- PostgreSQL applicatif doit être joignable sous `il14-serving-test:5432/il14`
  sur le réseau `il14-airflow_default`. Conserver l'instance existante. Le fichier
  `compose.serving.local.yml` sert uniquement à restaurer le conteneur absent
  depuis le volume externe existant, sans second serveur sur ce volume.
- Le réseau Kafka externe doit exister. Son nom est configurable avec
  `IL14_KAFKA_NETWORK`. Le broker doit annoncer `kafka:29092` sur ce réseau.
  Les traitements historiques peuvent fonctionner avec un broker arrêté.
- Le Compose Airflow ne démarre ni les producteurs, ni Bronze continu, ni l'interface
  Grafana. Les données de test sont publiées dans le PostgreSQL local désigné
  ci-dessus. Le dashboard de l'équipe doit lire cette même base et filtrer la
  bonne version ML. La datasource du Compose racine cible une autre instance.

Après vérification des volumes et de la configuration, pour une reconstruction locale autorisée :

```powershell
docker compose -f airflow/docker-compose.yml config -q
docker build -f airflow/Dockerfile.spark -t il14-spark:3.5.9 .
docker compose -f airflow/docker-compose.yml up -d --build
docker compose -f airflow/docker-compose.yml ps -a
docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow dags list-import-errors
docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow pools list
```

L'initialisation crée deux pools d'un slot, `il14_spark` et
`il14_grafana_refresh`. Le verrou local partagé `/home/spark/.il14.lock`
sérialise aussi les commandes des deux pools sur le runtime de 2 Gio. Une erreur
ou un dépassement de délai est propagé à Airflow. Rechercher `IL14_FAILURE`
dans les logs pour les échecs définitifs. Aucune notification externe n'est envoyée.

## Vérifications sans écriture métier

```powershell
python -B -m unittest discover -s airflow/tests -v
Get-Content -Raw airflow/tests/check_airflow.py | docker compose -f airflow/docker-compose.yml exec -T airflow-scheduler python -B -
```

## Rejeu et activation

Les tests suivants écrivent dans les destinations de test. Vérifier la disponibilité
des manifests et l'absence d'exécutions concurrentes. Utiliser une date logique
distincte pour chaque test CLI. Une date absente du stockage peut provoquer un
téléchargement MBTA. Pour les essais hors ligne, ne sélectionner que les dates
ayant un manifest valide.

```powershell
docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow dags test -c '{"service_date":"2026-11-16","route_id":"1"}' il14_daily_historical 2026-12-12T05:16:00Z
docker compose -f airflow/docker-compose.yml exec airflow-scheduler airflow dags test -c '{"dataset_id":"mbta-observed"}' il14_ml 2026-12-12T02:00:00Z
```

Le rapport est relu après écriture sous
`reports/daily/service_date=YYYY-MM-DD/route_id=1/report.json`.
Il rapproche les totaux de passages et la couverture GTFS, puis calcule la
ponctualité et la moyenne pondérée des retards. L'heure de chaque ligne est UTC.
Les empreintes LAMP et GTFS identifient les entrées. La publication historique
remplace uniquement le périmètre date et ligne dans les deux tables observées.

Dans le laboratoire, le DAG ML planifié exige la variable Airflow
`il14_sim_dataset=sim:<run-id>`. Le mode manuel reste sur `mbta-observed` par
défaut. Pour un test manuel du simulateur, fournir
`dataset_id=sim:<run-id>`. La version associe cet identifiant sans préfixe
et la date logique UTC. Le même run réutilise les mêmes données de test et le
même modèle terminé. Le contrôle vérifie les dates et les MAE sans imposer
que le modèle batte la baseline. Les prédictions portent sur le holdout.
En laboratoire, ou si Gold live est absent, seules les deux tables ML de la version demandée sont
alimentées. Pour la publication horaire, le refresh commun de l'équipe lit les
snapshots Hudi. Le traitement horaire conserve la version publiée la plus récente.
Si des prédictions Hudi existent avant tout serving, renseigner `IL14_MODEL_VERSION`.

Avant d'activer Silver, vérifier les trois topics `positions_vehicules`,
`predictions_arrets`, `horaires_theoriques`. Pour inclure `stop_events_v1`,
activer `IL14_ENABLE_STOPS=true` avec `IL14_GTFS_URI` pointant sur la référence
GTFS extraite et immuable. Les checkpoints sont ceux de `spark/stream.py`.
Ne jamais partager un checkpoint avec un stream continu actif. Avant de basculer,
mettre Silver en pause, attendre la fin des jobs et configurer
`IL14_STREAM_MODE=continuous` pour bloquer les lancements bornés. Inverser la
procédure au retour, après arrêt effectif du flux continu externe. Les processus
lancés hors du wrapper ne sont pas couverts par son verrou.

Tester Gold sur une échéance correspondant aux données de Silver. Une fenêtre
vide ignore la publication. Des clés Gold dupliquées bloquent le refresh.
Un cron à la minute ne garantit pas un délai de traitement inférieur à une minute.
