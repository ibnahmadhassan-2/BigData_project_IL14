# Validation locale après retrait du calendrier Silver

## Contrôles du 15 décembre 2026

Sur la branche `feat/student-b-airflow`, le laboratoire Docker `il14-lab`
fonctionne en mode séparé. Les dates des runs sont les dates logiques UTC.

| Contrôle | Résultat constaté |
|---|---|
| Python et Airflow | 27 fichiers compilés en mémoire, 6 tests unitaires réussis. Contrats DAG, routage du laboratoire et adaptateur Spark vérifiés. Les appels SSH et le dispatch CLI des tests de contrat sont simulés. |
| Découverte | Aucune erreur d’import. `airflow dags list --local` trouve trois DAGs métier et aucune copie Silver. Les deux pools métier ont chacun un slot. |
| ML du 15 à 02 h | Trois échecs de resolve_model avant entraînement. Variable absente. Le contrôle Spark sur sim:il14-dec07-11 a confirmé les 7–10 décembre pour l’entraînement et le 11 pour le test. Après rétablissement de la variable, le même run a réussi ses six tâches. |
| Modèle il14-dec07-11-20261215T020000Z | PostgreSQL contient 5 256 prédictions et 5 256 évaluations de cette version. Les panneaux 4, 6, 12 et 14 renvoient des résultats. MAE affichée de 136,5 s contre 171,2 s pour la référence. Il s’agit d’une simulation existante. |
| Horaire du 15 à 16 h 10 | Le refresh global refusait de vider il14_delay_predictions. Le bucket Kafka contenait uniquement le modèle observé alors que la version publiée était simulée. Après limitation de la transaction aux relations live du laboratoire séparé, le rejeu a réussi ses quatre tâches. Huit clés horaires distinctes au total et 56 positions dans PostgreSQL. Les trois versions ML et les 155 lignes horaires observées sont présentes. |
| Fenêtre vide | Un run antérieur du 15 a ignoré la vérification et la publication. Le test de contrat vérifie le skip sur un résultat de zéro et la poursuite sur un résultat positif. |
| Quotidien du 14 à 17 h | Sept tâches en succès dans l’historique. Sans relancer l’ingestion, relecture du manifest, contrôle des deux empreintes et recalcul Spark identique au JSON MinIO du 13 pour la ligne 1. PostgreSQL confirme 1 745 passages sur 21 heures. |
| Grafana | Les 16 requêtes ont répondu sans erreur sur les périodes testées. Certains panneaux sont vides selon les dates et le modèle sélectionnés. |

### Bascule sur les checkpoints du laboratoire séparé

Le 15 décembre, le run borné de 16 h 11 UTC était incomplet. La tâche positions
avait réussi et MBTA n’avait pas démarré. Après contrôle de l’absence de
tâches actives et de JVM sur le worker, l’API Airflow a enregistré ce run en
échec. Le DAG et les deux copies restent suspendus et marqués is_stale.
Les fichiers de répétition Silver ont reçu le suffixe local .disabled.
L’historique reste consultable. Aucune erreur d’import au contrôle final.

Les conteneurs il14-lab-live-positions et il14-lab-live-mbta ont démarré à
16 h 47 UTC sur le réseau il14-lab_default, avec la politique unless-stopped.
Ils reprennent les checkpoints d’origine sous il14-kafka-test/checkpoints/silver.
Les offsets ci-dessous sont des sommes par topic sur les trois partitions.

| Source | Avant bascule | Dernier lot avant redémarrage | Après redémarrage |
|---|---|---|---|
| positions_vehicules | 14 · 1 794 | 18 · 4 781 | 19 · 4 810 puis 32 · 5 209 |
| predictions_arrets | 4 · 17 200 | 5 · 64 393 | 6 · 71 079 |
| horaires_theoriques | 4 · 56 904 | 5 · 56 904 | 6 · 56 904, identique au broker au contrôle |

Les redémarrages Docker ont été effectués séparément à 16 h 50 et 16 h 53 UTC.
Les deux objets metadata des checkpoints ont conservé leurs ETag. Les identifiants
Spark sont restés b5c9992d-a8cb-4a0f-987c-04b24e075fed pour positions et
3cc953f2-2297-40f4-b9e2-3ee15812c86f pour MBTA. Des erreurs de fermeture
Py4J et Spark sont apparues à l’arrêt de positions. La reprise a validé le
lot suivant et les journaux des deux nouveaux processus ont confirmé les écritures.
Le contrôle du réseau, des commandes des conteneurs, du worker et des runs
Airflow n’a révélé aucun deuxième writer sur les mêmes tables.

Relecture Spark en lecture seule vers 16 h 56 UTC, flux actifs. Chaque table
a été lue séparément. Les commits Hudi peuvent précéder la validation du
micro-lot Kafka qui les produit.

| Snapshot Silver | Lignes | Clés distinctes | Dernier instant Hudi lu |
|---|---:|---:|---|
| vehicle_positions_v1 | 5 208 | 5 208 event_id | 20261215165522721 |
| mbta_schedules_v1 | 56 904 | 56 904 record_id | 20261215160749412 |
| mbta_predictions_v1 | 73 331 | 73 331 record_id | 20261215165520884 |
| mbta_stop_delays_v1 | 126 462 | 126 462 record_id | 20261215165436007 |

Les trois DAGs sont actifs, leurs derniers runs sont en succès et leurs
contrats de calendrier et de routage ont été revérifiés. Ces runs ont précédé
la bascule. Le test de reprise porte sur les conteneurs de streaming, sans
redémarrage complet de Docker Desktop. Voir le [guide de reprise](GUIDE_LOCAL.md#silver-continu).

### Essai de streaming isolé avant bascule

L’essai utilise les topics réels du broker privé et le préfixe neuf
`s3a://il14-test/validation/continuous-e0cfbabe1729`. Les sources sont
testées successivement avec `start_stream(..., trigger="continuous")`.
Les deux lots positions ont lu 3 505 puis 55 entrées. Le snapshot contient
3 559 lignes. Pendant le traitement MBTA, une autre JVM a exécuté
`refresh_hours` puis le contrôle `verify-hourly` sur cette racine isolée
pour la fenêtre du 14 à 16 h au 15 à 16 h UTC. Sept clés horaires validées.
Aucune publication PostgreSQL depuis ce préfixe.

Les lots MBTA 0 et 1 ont lu 106 875 puis 7 551 entrées. La somme des offsets
de predictions_arrets passe de 49 971 à 57 522. Celle de horaires_theoriques
reste à 56 904. Les deux requêtes étaient actives après leur deuxième lot,
sans exception. Les commits 0 et 1 existent pour chaque checkpoint isolé.
Les snapshots MBTA relus contiennent 56 904 horaires, 57 522 prédictions et
100 553 retards appariés. Les sondes Spark et Gold ont terminé avec le code 0.
Le premier lot MBTA a pris environ 406 secondes, le deuxième 71 secondes.
L’intervalle cible de dix secondes ne garantit donc pas cette latence.

Pendant cet essai préliminaire, les derniers commits du bucket il14-kafka-test
sont restés à 14 pour positions et 4 pour MBTA, avant la bascule permanente.
L’essai ne valide ni une exploitation permanente ni le démarrage de Bronze.
Les données de validation et les checkpoints sont conservés.

## Archive du 13 décembre 2026

> Archive de l’ancienne architecture à quatre DAGs. Les essais Silver en AvailableNow et les copies @once ne prouvent pas le streaming continu. Voir le [guide actuel](GUIDE_LOCAL.md#silver-continu).

Base ab26cec, branche feat/student-b-airflow, modifications locales non commitées.
[Commandes de reproduction](GUIDE_LOCAL.md) et [premiers tests indépendants](VALIDATION_LOCALE.md).
Laboratoire Docker il14-lab, stockage et PostgreSQL distincts de l'ancienne pile.
Aucun accès au broker hôte ni au VPS. Les horaires des runs indiquent la date logique UTC.

## Clôture des trois critères ouverts le 13 décembre 2026

**Recette locale 20/20** selon le barème en fin de rapport. Le démarrage
depuis GitHub reste à faire après publication. Vérification directe du classeur
Projets_BigData_ADIA_IL_ISSE (1).xlsx, feuille IL ligne 18, colonne K et Guide
général lignes 46, 48 et 66. Contrats consultés dans contracts/team/student-a
à student-d, notamment B pour les crons et D pour le découpage par jours.

### 1. Nouvelle journée historique

DAG original il14_daily_historical. Cron 0 12 * * * America/New_York inchangé.
Le scheduler a créé scheduled__2026-12-12T17:00:00+00:00, sept tâches sur sept
réussies. L'échéance était déjà due au moment de la levée de pause. Exécution
réelle le 13 décembre de 15 h 32 min 59 à 15 h 37 min 02 UTC. Il ne s'agit
pas d'une observation en temps réel à midi.

Avant l'essai, les manifests se limitaient aux 16–20 novembre. Le journal
task_id=ingest_bronze de ce run contient les deux téléchargements. Les réponses
HEAD initiales étaient HTTP 200. Sources publiques utilisées :

- [LAMP du 11 décembre](https://performancedata.mbta.com/lamp/bus_vehicle_events/20261211.parquet), 27 093 309 octets, 389 221 lignes.
- [Horaires GTFS 2026](https://performancedata.mbta.com/lamp/gtfs_archive/2026/stop_times.parquet), 98 471 283 octets, 17 817 165 lignes dont 4 879 950 valides pour la journée.

Dans il14-test, reports/daily/service_date=2026-12-11/route_id=1/report.json
indique 1 887 passages rapprochés sur 1 887, 135,3386 s de retard moyen,
42,2893 % de ponctualité et 23 clés horaires publiées en base. Rejeu manuel
du même DAG à la date logique du 12 décembre 17 h 01, sept succès, code 0.
Les deux SHA-256 sont identiques avant et après rejeu pour chaque objet.

| Objet | Empreinte SHA-256 |
|---|---|
| Manifest | 9de2523ed8bad3c455df723ba78b863c6cb5c616f25a086210b3c3c4b55b6118 |
| Rapport | b23b87c91075643b891dbbb62a7d0a8553a54bf41cdff7f2c82616c499dcb4e3 |

Après rejeu, lecture snapshot indépendante sur S3A filtrée par date et ligne.
Silver contient 1 887 stop_key distinctes pour 1 887 lignes et Gold 23 metric_id
distincts pour 23 lignes. Derniers commits 20261213154323321 et 20261213154421847.
PostgreSQL conserve 23 clés et 1 887 passages. Idempotence des données métier
malgré les nouveaux commits techniques.

### 2. ML quotidien sur le simulateur

Les buckets accessibles ne contenaient pas silver/stop_delays_v1. La petite
fixture du dépôt couvrait un jour. Utilisation sans fusion du générateur
simulator/replay.py de 9fa6e81, graine 14, ligne 1, [GTFS MBTA](https://cdn.mbta.com/MBTA_GTFS.zip)
d'empreinte 3e8bd50f47177308431f1fee9c646ba83a81a58600976ff359522a97101eb0ef.
Transport fichier hors ligne et offsets synthétiques uniquement pour préparer
l'entrée ML. Schéma stop_event, process_stops de C, upserts Hudi, puis
latest_simulated_rows et split_service_dates de D. Aucun message Kafka ajouté.
Les 25 896 événements ont tous été acceptés. Les 7, 8, 9 et 10 décembre
fournissent chacun 5 160 exemples, le 11 en fournit 5 256.

Le scheduler a lancé le DAG original il14_ml avec le cron 0 2 * * * UTC
inchangé. Run scheduled__2026-12-13T02:00:00+00:00, six tâches réussies,
exécution réelle après levée de pause de 15 h 39 min 05 à 15 h 42 min 01 UTC.
Le XCom resolve_model et les métadonnées confirment sim:il14-dec07-11 et
il14-dec07-11-20261213T020000Z. Le contrôle de la variable il14_sim_dataset
empêche le repli automatique sur les observations lors du run planifié local.

- Nouveau RandomForestRegressor, 20 640 lignes d'entraînement et 5 256 de test.
- 28 objets sous models/delay_v1/il14-dec07-11-20261213T020000Z/ et statut complete.
  SHA-256 de metadata.json 823e76995cc04286e7cdf6e0a93a35cbde59577a0b23e1b36d167063263ecea2.
- MAE vérifiée dans evaluate et PostgreSQL, 136,4636 s contre 171,1941 s pour la
  baseline. 5 256 prédictions distinctes et conservation des 1 794 observées.
- Copie Grafana il14-local, filtre Model version. L'API de la datasource a retourné
  23, 23, 1 et 1 lignes aux panneaux 4, 6, 12 et 14. MAE affichée 136,5 s contre 171,2 s.

Les quatre requêtes ont été contrôlées sur la copie locale. Le dashboard original
de D reste inchangé. Le bucket Kafka séparé conserve son ancien instantané ML.
Ne pas relancer de publication globale depuis cet instantané après mise à jour
du modèle. Utiliser le mode unifié sur volumes neufs pour les futures intégrations.

### 3. Reproduction locale indépendante

Clone local --no-hardlinks de feat/student-b-airflow à ab26cec, index et arbre
initialement propres. Ajout par copie des 53 chemins de PARTAGE.md et des deux
dépendances scripts/bronze/historical_pipeline.py et scripts/common/historical_targets.py.
Aucun secret, volume ou fichier .env.local récupéré. prepare.py a généré les
paramètres et la copie de dashboard. Voir GUIDE_LOCAL.md pour les commandes.
La pile il14-proof a démarré via up -d --build avec un réseau neuf et six volumes
broker, db, grafana, logs, socket et storage. Images applicatives distinctes,
cache Docker local réutilisé. Aucun ajustement manuel dans les conteneurs.

- API 3.1.0 HTTP 200 après démarrage, scheduler healthy, Spark 3.5.9, Kafka,
  Grafana et PostgreSQL healthy, broker-init sorti avec 0. MinIO accessible,
  bucket il14-test créé automatiquement et vide. Aucune migration manuelle.
- Deux pip check réussis, socket accessible et connexion Unix établie,
  accès TCP vers db, kafka, store et grafana. Requête SQL depuis Grafana vers
  la base il14 sous le rôle il14_reader, 16 panneaux provisionnés.
- Quatre DAGs métier suspendus, deux DAGs de démonstration suspendus, zéro erreur
  d'import. Pools il14_spark et il14_grafana_refresh à un slot. Aucune connexion
  Airflow manuelle nécessaire. Aucun traitement métier relancé dans ce clone.

La preuve concerne l'installation du lot candidat depuis une base Git locale
vierge. Elle ne mesure ni un téléchargement sans cache ni la disponibilité
du lot sur GitHub. Les deux DAGs ont été suspendus après les essais et le
laboratoire n'a plus de run actif. La ponctualité à l'heure murale et la tenue
sur plusieurs cycles consécutifs ne sont pas mesurées.

## Contre-vérification du 13 décembre 2026

Les contrôles suivants ont relu les preuves de la recette sans réactiver de DAG,
réentraîner le modèle ni reconstruire les services.

| Source relue | Résultat confirmé |
|---|---|
| Airflow, tables dag_run et dag | Deux runs métier scheduled réussis et un rejeu manuel quotidien réussi. Les dates logiques et les heures effectives diffèrent après la levée de pause. |
| Journal ingest_bronze et MinIO | Deux URL téléchargées. Les SHA-256 du manifest, du rapport et des métadonnées du modèle concordent avec les trois empreintes ci-dessus. |
| Chronologies Hudi | Silver 20261213153500688 puis 20261213154323321. Gold 20261213153551235 puis 20261213154421847. Les comptages des snapshots proviennent du test de rejeu initial. |
| PostgreSQL applicatif | 23 clés horaires sur 23 et 1 887 passages le 11 décembre pour la ligne 1. 5 256 prédictions simulées distinctes et 1 794 observées distinctes. |
| Grafana, check_grafana.py --sim-model il14-dec07-11-20261213T020000Z | Panneaux 4, 6, 12 et 14 relus. MAE de 136,5 s et baseline de 171,2 s. |
| Clone indépendant et pile il14-proof | 55 chemins candidats comparés octet par octet. Seuls les quatre documents GUIDE_LOCAL.md, PARTAGE.md, README.md et VALIDATION_LAB.md diffèrent depuis la construction. Réseau il14-proof_default et six volumes distincts. |
| Métadonnées des deux piles | Quatre DAGs métier suspendus par pile, zéro run actif ou en file, zéro erreur d'import. Les deux pools métier ont chacun un slot. |

Le score couvre le déclenchement du scheduler à l'échéance logique prévue.
Une observation à l'heure exacte, sans pause préalable, et un clone distant
sans ajout de fichiers restent hors de cette preuve locale.

## Preuves antérieures à cette clôture

| Traitement | Exécution du scheduler | Contrôle des sorties |
|---|---|---|
| Silver | il14_silver 13/12 14 h 59 réussi, copie once_kafka_silver 21/11 18 h réussie | Deux flux bornés, retry positions 2/2 au sens de deux tentatives effectuées, deuxième passage manuel à 18 h 01 |
| Gold | il14_hourly 13/12 14 h 10 réussi avec vérification et publication skipped faute de données récentes | once_kafka_hourly puis DAG original manuel du 22/11 à 01 h 10 réussis, quatre tâches et refresh complet |
| ML | once_ml du 12/12 à 02 h, six tâches réussies | Version mbta-observed-20261212T020000Z réutilisée, 1 794 prediction_id distincts |
| Quotidien | once_daily du 17/11 à 17 h, sept tâches réussies | Service du 16 novembre, ligne 1, rapport relu dans MinIO |
| Cas négatif | once_timeout_probe volontairement failed | Timeout de 3 s, AirflowTaskTimeout et trace IL14_FAILURE |

Les copies once_* exécutent le code métier sous @once. Les copies fichier once_silver
et once_hourly ont aussi réussi. Les sondes calendar_il14_daily_historical et
calendar_il14_ml ont vérifié les échéances du 17/11 à 17 h et du 12/12 à 02 h.
Elles utilisent une fenêtre passée bornée avec rattrapage et contrôlent seulement la
date logique. Après mesure, la sonde a été retirée du dossier de découverte et son
code a été séparé des imports des DAGs métier pour éviter une double découverte.
La validation ultérieure des deux DAGs originaux est consignée aux sections 1 et 2.
Les tests lab_contracts vérifient les prochaines dates, dont midi à Boston en été
et en hiver, les callbacks, timeouts, retries, pools, catchup=False et max_active_runs=1.
Les deux pools il14_spark et il14_grafana_refresh ont chacun un slot. Le serveur Unix
sérialise aussi les jobs des deux pools. Un writer externe échappe à ce verrou.

## Kafka, Hudi et reprise

Broker il14-lab-kafka-1 sans port hôte. Trois partitions par topic, réplication 1.
Le script kafka_seed valide les schémas du dépôt avant chaque publication.
Dans il14-kafka-test, checkpoints/silver/vehicle_positions_v1 enregistre les
lots 0 et 1, position de lecture de la partition 1 passée de 1 à 2.
checkpoints/silver/mbta_live_v1 contient le lot 0 avec un message de chaque
topic horaires_theoriques et predictions_arrets. Une exception de test après
upsert et avant validation du lot 0 a forcé un vrai retry. Ce test ne coupe pas
brutalement le conteneur. Le rejeu de la même position conserve une seule clé.

| Snapshot après rejeu | Commits terminés observés | Résultat |
|---|---|---|
| silver/vehicle_positions_v1 | 20261213144800850, 20261213144914114, 20261213145453078 | 1 event_id, offset 1 |
| silver/mbta_schedules_v1 | 20261213144958917 | 1 horaire |
| silver/mbta_stop_delays_v1 | 20261213145031534 | 1 record_id, −639 s |
| gold/route_hourly_v1 | 20261213145202242, 20261213145606639 | 1 metric_id, ligne 66 le 21/11 19 h, −639 s |

Fenêtre Gold [21/11 01 h, 22/11 01 h[ UTC. Le contrôle recalcule les agrégats
depuis Silver et compare les clés, les valeurs et la cardinalité hors computed_at.
La vérification du cron sur une fenêtre vide a également produit des erreurs
Spark de libération de blocs broadcast dans les logs. Code de sortie 0 et
publication ignorée. À surveiller avec C sur une charge plus longue.

Les deux premières lectures incrémentales de la sonde étaient vides. La relecture
de probe_583d54837a dans une nouvelle session après redémarrage du worker confirme
la persistance. Le test corrigé lit les métadonnées Hudi, désactive le data skipping
et commence à l'instant demandé du second commit. Exécution finale sur
s3a://il14-test/validation/probe_0b5d5533d6, commits 20261213145857639 et
20261213145917348. Snapshot a=2 et b=1, incrément a=2 seul. Code 0.
Commande à exécuter hors concurrence après le scénario Kafka et son rejeu.
Chaque invocation ajoute une table de sonde privée.

```powershell
docker exec il14-lab-spark-1 python -B /app/local/hudi_check.py --kafka
python -B -m unittest discover -s airflow/tests -v
docker exec il14-lab-db-1 psql -U postgres -d airflow -c "select dag_id,run_type,logical_date,state from dag_run order by dag_id"
docker exec il14-lab-db-1 psql -U postgres -d airflow -c "select dag_id,is_paused from dag"
docker exec il14-lab-db-1 psql -U postgres -d il14 -c "select model_version,count(*),count(distinct prediction_id) from il14_delay_predictions group by 1"
docker exec il14-lab-db-1 psql -U postgres -d il14 -c "select route_id,hour_start,predicted_mean_delay_seconds from il14_route_hourly"
```

## Rapports, ML et Grafana

Le classeur Projets_BigData_ADIA_IL_ISSE (1).xlsx, IL!K18, demande le chargement
des horaires théoriques et le rapport quotidien. La chaîne LAMP et GTFS traite
ces deux besoins sur archives avec manifest. Rapport JSON par date et ligne,
couverture GTFS, heures UTC, ponctualité et retard pondéré. Les cinq empreintes
SHA-256 concordent entre les deux environnements et le rejeu du 16 reproduit
le même JSON (préfixe a559db20c38fca04). Le premier chargement sans manifest
a ensuite été vérifié sur la journée du 11 décembre, comme indiqué en section 1.

Le modèle existant a utilisé 7 476 passages puis 1 794 en test. MAE 303,73 s
contre 343,24 s pour la baseline. Empreinte de l'inventaire des 21 objets du
modèle 75b9a4c0dac95b7fcbab2de8cc242ff39dda49606688880892a0ddcb809de857.
Le jeu observé est distinct de sim:<run-id> demandé pour l'activation collective.
Les quatre messages Kafka de ce test ne servent pas à l'apprentissage.

La copie il14-local utilise la même datasource de test avant et après rejeu.
check_grafana.py a obtenu 16 réponses sans erreur, chacune avec des lignes.
PostgreSQL contient 111 clés horaires distinctes, 9 270 passages, une position,
une ligne Gold live et 1 794 prédictions distinctes. Dans Edge les panneaux
1, 2, 4, 7, 11, 13 et 15 montrent la carte avec marqueur, l'avance, la série ML,
la fraîcheur, 106 s de retard moyen, 45,3 % de ponctualité et les répartitions
par ligne et par heure. Les captures locales .validation/panel*.png sont ignorées.
Le panneau 7 affiche ALERT pour la position ancienne et NO DATA pour les estimations
d'arrêts. Aucun test de notification externe ni du dashboard original de D.

## Barème de recette Airflow après clôture

Un point par critère vérifié, zéro pour un critère incomplet. Chaque point vaut
5 % pour donner le même poids aux preuves élémentaires. Ce barème local ne
constitue ni une note du professeur ni une mesure du projet collectif.

| Domaine | Points | Critères acquis | Critère restant |
|---|---|---|---|
| Infrastructure | 4/4 | services et imports, socket et sérialisation, volumes et isolation, installation sur clone local vierge complété du lot candidat | — |
| Silver | 4/4 | trois topics, rapprochement, reprise et déduplication, cron original | — |
| Gold | 3/3 | fenêtre et contrôles, rejeu et publication, cron original | — |
| ML | 3/3 | évaluation et prédictions, réemploi du modèle, cron original sur historique simulateur accepté par le code de D | — |
| Quotidien | 3/3 | lecture GTFS et LAMP, rapport reproductible, cron original avec nouvelle archive | — |
| Grafana | 2/2 | données SQL et pool partagé, affichage local | — |
| Résilience | 1/1 | propagation d'erreur et callback local | — |

Avant la reprise, 17/20 = 85 %. Calcul final (4 + 4 + 3 + 3 + 3 + 2 + 1) / 20 = 100 %. Contre-calcul 85 % + 3 × 5 % = 100 %.
Tests hors ligne 5/5. Les tests de laboratoire ne couvrent ni les producteurs de A
ni Bronze continu. Les recommandations d'intégration sont dans GUIDE_LOCAL.md.
