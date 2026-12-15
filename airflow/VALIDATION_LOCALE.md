# Première validation sur la base Git ab26cec

> Archive de l’ancienne architecture à quatre DAGs. Les essais Silver en AvailableNow et les copies @once ne prouvent pas le streaming continu. Voir le [guide actuel](GUIDE_LOCAL.md#silver-continu).

Ce relevé concerne l'ancienne pile. Les essais ultérieurs avec Kafka, Grafana et le scheduler sont dans [VALIDATION_LAB.md](VALIDATION_LAB.md).

Les fichiers Airflow sont des modifications locales. Les contrôles ci-dessous
ont été réalisés avec Airflow 3.1.0, le runtime Spark 3.5.9 reconstruit, MinIO
`il14-test` et la base locale `il14-serving-test`. Le broker ne contenait aucun
topic applicatif. Aucun événement n'a été publié et aucun topic créé.

## Runs manuels Airflow

La commande `airflow dags test` a été exécutée dans le scheduler. Les dates
logiques ci-dessous servent à retrouver les runs dans Airflow. Les tests CLI ne
mesurent pas le fonctionnement périodique du scheduler. Le verrou partagé
sérialise les commandes Spark même lorsque deux tests CLI se chevauchent.

| DAG | Date logique UTC | Date de service | Tâches réussies | Passages | Heures |
| --- | --- | --- | --- | --- | --- |
| il14_daily_historical | 2026-12-12 04:11 | 2026-11-16 | 7/7 | 1 852 | 22 |
| il14_daily_historical | 2026-12-12 04:17 | 2026-11-17 | 7/7 | 1 925 | 22 |
| il14_daily_historical | 2026-12-12 04:18 | 2026-11-18 | 7/7 | 1 893 | 22 |
| il14_daily_historical | 2026-12-12 04:19 | 2026-11-19 | 7/7 | 1 806 | 22 |
| il14_daily_historical | 2026-12-12 04:20 | 2026-11-20 | 7/7 | 1 794 | 23 |
| il14_ml | 2026-12-12 02:00 | 2026-11-20 en test | 6/6 | 1 794 prédictions | — |

Les cinq manifests LAMP et GTFS existaient avant les essais. Les rapports JSON
de la ligne 1 ont été relus dans MinIO. Le total PostgreSQL correspond à 9 270
passages et 111 clés horaires distinctes. Le test ML porte sur la version
`mbta-observed-20261212T020000Z`. Le modèle a utilisé les 7 476 passages du 16
au 19 novembre pour l'entraînement. Les 1 794 identifiants de prédiction sont
distincts. La MAE recalculée dans PostgreSQL est de 303,7305 secondes contre
343,2358 secondes pour la baseline zéro, sur une seule journée de test.

```sql
SELECT service_date, route_id, count(*), sum(matched_visit_count)
FROM il14_observed_route_hourly GROUP BY 1, 2 ORDER BY 1, 2;

SELECT model_version, count(*), count(DISTINCT prediction_id)
FROM il14_delay_predictions GROUP BY 1;

SELECT model_version, count(*),
       avg(abs(actual_delay_seconds - predicted_delay_seconds)) AS mae,
       avg(abs(actual_delay_seconds)) AS baseline
FROM il14_model_evaluation GROUP BY 1;
```

## Autres contrôles

- Cinq tests Python hors ligne réussis. Les deux configurations Compose Airflow
  (avec ou sans restauration de la base applicative) passent `config -q`.
- Les quatre DAGs sont en pause, zéro erreur d'import. Les deux pools ont un slot.
- Les horaires, dépendances, retries et erreurs SSH simulées sont vérifiés par
  `tests/check_airflow.py`. Les arguments des commandes sont vérifiés par
  `tests/check_runtime.py` dans le runtime Spark avec exécution simulée.
- Silver Kafka, Gold horaire live, le refresh JDBC complet, le mode simulateur,
  l'interface Grafana et la reprise après interruption restent à tester. La
  branche historique utilise des transactions PostgreSQL ciblées quand Gold live
  est absent. Le dashboard de l'équipe filtre actuellement une autre version ML.
