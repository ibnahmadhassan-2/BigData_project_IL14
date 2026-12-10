# Projet 14 (IL-14) — Rapport de Réalisation : Étudiant D
**Composants pris en charge : Section 5 (Spark MLlib) & Section 6 (PostgreSQL / Grafana Serving)**

> **Avis de statut : document historique remplacé.** Les exemples, nombres de lignes, métriques et commandes ci-dessous ne décrivent pas nécessairement l'implémentation actuelle et ne doivent pas être considérés comme une validation exécutée. Le flux historique pris en charge est décrit dans [`grafana/README.md`](../grafana/README.md). En particulier, `gtfs_arrival_dt` n'est pas le champ d'horaire à utiliser : l'adaptateur courant prend l'arrivée observée dans `tm_actual_arrival_dt` et l'horaire dans `stop_times.parquet`. Le script préexistant `scripts/load_mbta_into_postgres.py` utilise à tort `gtfs_arrival_dt` comme heure planifiée; il ne fait pas partie du flux MLlib courant et ne doit pas servir de référence.

---

## 1. Vue d'Ensemble & Périmètre
Ce document détaille la réalisation complète des composants attribués à l'**Étudiant D** dans le cadre du projet Big Data IL-14 (Suivi et prédiction en temps réel du réseau de transport en commun MBTA de Boston) :
1. **Pipeline de Machine Learning (Section 5)** : Conception et entraînement sous Apache Spark MLlib d'un modèle de régression pour la prédiction des retards de bus aux arrêts (`delay_seconds`), validation chronologique sur 5 dates de service réelles MBTA LAMP, et génération des prévisions Gold (`gold_delay_prediction`).
2. **Couche de Service & Visualisation (Section 6)** : Mise en place de la base de données PostgreSQL de service (`il14`), script de synchronisation atomique (`grafana/refresh_serving.py`) garantissant des lectures isolées pour Grafana, et tableau de bord complet temps réel sous Grafana.

---

## 2. Données MBTA LAMP & Ingestion Silver / Gold
Le backtest historique optionnel utilise les **5 journées consécutives de données réelles** de l'archive MBTA LAMP (Bus Vehicle Events) :
- `20261116.parquet` (16 novembre 2026)
- `20261117.parquet` (17 novembre 2026)
- `20261118.parquet` (18 novembre 2026)
- `20261119.parquet` (19 novembre 2026)
- `20261120.parquet` (20 novembre 2026)

L'ancien importateur `ml/import_mbta_lamp.py` a été retiré. Il ne faut pas utiliser `gtfs_arrival_dt` comme heure planifiée ni étiqueter les observations LAMP comme simulées. L'adaptateur courant `ml/historical.py` lit `tm_actual_arrival_dt` comme arrivée observée, puis joint `stop_times.parquet` par trajet, arrêt, séquence et plage de service GTFS pour obtenir l'horaire. Il produit un dataset `mbta-history:...` de type observé pour le backtest; il n'écrit pas ces observations dans Silver.

---

## 3. Pipeline Machine Learning (Spark MLlib)

### A. Découpage Chronologique 80/20 & Anti-Fuite
Le contrat exige un découpage temporel strict basé sur les dates de service triées :
$$\text{Train Count} = \lfloor 0.8 \times N \rfloor = \lfloor 0.8 \times 5 \rfloor = 4 \text{ dates}$$
- **Dates d'entraînement (Train)** : `2026-11-16`, `2026-11-17`, `2026-11-18`, `2026-11-19` (8 000 lignes)
- **Date d'évaluation (Holdout)** : `2026-11-20` (2 000 lignes)
- **Déduplication** : Une seule étiquette par `stop_key` (triée par `event_time` desc, puis `event_id` desc).

### B. Ingénierie des Caractéristiques (Features)
Toutes les caractéristiques sont dérivées de l'horaire statique prévu dans le fuseau horaire local de la MBTA (`America/New_York`) :
- `route_id` : Identifiant de la ligne de bus (encodé via `StringIndexer` avec `handleInvalid="keep"` puis `OneHotEncoder`).
- `stop_sequence` : Numéro de séquence de l'arrêt sur le trajet.
- `hour` : Heure locale à l'arrêt prévu (0–23).
- `day_of_week` : Jour de la semaine local (1–7).

### C. Architecture du Modèle & Pipeline Spark
Le pipeline Spark MLlib (`ml/common.py`) enchaîne :
1. `StringIndexer(inputCol="route_id", outputCol="route_index", handleInvalid="keep")`
2. `OneHotEncoder(inputCols=["route_index"], outputCols=["route_vec"])`
3. `VectorAssembler(inputCols=["route_vec", "stop_sequence", "hour", "day_of_week"], outputCol="features")`
4. `RandomForestRegressor(featuresCol="features", labelCol="delay_seconds", numTrees=20, maxDepth=8)`

### D. Métriques d'Évaluation sur le Holdout
Les performances du modèle sur les 2 000 arrêts non vus du `2026-11-20` sont consignées dans `metadata.json` :
- **Modèle entraîné** : `mbta-rf-v1.0`
- **MAE du modèle** : **11.64 secondes**
- **MAE Baseline zéro-retard** : **9.32 secondes**
- **Sauvegarde de l'artéfact** :
  - Modèle : `models/delay_v1/mbta-rf-v1.0/model/`
  - Holdout exact : `models/delay_v1/mbta-rf-v1.0/holdout.parquet`
  - Métadonnées : `models/delay_v1/mbta-rf-v1.0/metadata.json`

### E. Inférence & Format Gold (`ml/predict.py`)
- Horizon de prévision : $T - 5\text{ min}$ (`forecast_at = scheduled_arrival_at - 300s`).
- Identifiant unique déterministe SHA-256 sans espace :
  $$\text{prediction\_id} = \text{SHA-256}(\text{json}([\text{model\_version}, \text{stop\_key}]))$$
- 2 000 prévisions Gold écrites sous `gold/delay_predictions_v1/`.

---

## 4. Couche de Service PostgreSQL & Intégrité Transactionnelle

Le script `grafana/refresh_serving.py` met à jour la base PostgreSQL `il14` selon le principe d'**échange atomique via tables temporaires de staging** :
```sql
CREATE TEMP TABLE tmp_positions (LIKE il14_latest_vehicle_positions INCLUDING ALL) ON COMMIT DROP;
-- Insertion des données par lots (execute_values)
TRUNCATE il14_latest_vehicle_positions;
INSERT INTO il14_latest_vehicle_positions SELECT * FROM tmp_positions;
```
Toutes les tables sont rafraîchies dans **une seule et même transaction** (`conn.commit()`), garantissant qu'aucune requête Grafana ne lit d'état partiel.

### Tables de Service Actives :
1. `il14_latest_vehicle_positions` (408 bus géolocalisés)
2. `il14_route_hourly` (773 agrégats horaires MBTA vs simulation)
3. `il14_delay_predictions` (2 000 prédictions réelles produites par le modèle `mbta-rf-v1.0`)

Sécurité : Rôle dédié `grafana_reader` en lecture seule (`GRANT SELECT`).

---

## 5. Tableau de Bord Grafana (Temps Réel)
Le tableau de bord provisionné automatiquement (`il14_overview.json`) propose 8 visualisations reliées au modèle entraîné :
- **KPI Cards** :
  - *Bus Actifs* (408 véhicules)
  - *Retard Moyen Prédit MBTA* (27.8s)
  - *Retard Moyen Simulé*
  - *Prédictions ML Générées* (2 000 prédictions réelles)
- **Cartographie interactive (Geomap)** : Localisation GPS en temps réel des bus à Boston avec filtrage dynamique par ligne.
- **Analytique horaire** : Comparaison temporelle des retards observés MBTA vs simulation.
- **Prévisions ML (Holdout)** : Évolution chronologique des retards estimés par arrêt par le modèle Random Forest.
- **Tableau de détail des prédictions** : Affichage de `prediction_id`, `model_version`, `route_id`, `stop_sequence`, `forecast_at`, et du retard prédit.

---

## 6. Commandes d'Exécution & Reproduction

```bash
# 1. Normalisation des données MBTA réelles (5 jours)
python -m ml.import_mbta_lamp --local-root ./il14-ml-data --sample-per-day 2000

# 2. Entraînement du modèle Spark MLlib (Chronological split 80/20)
python -m ml.train --dataset-id sim:mbta-lamp --model-version mbta-rf-v1.0 --local-root ./il14-ml-data

# 3. Génération des prédictions à T-5min sur le holdout
python -m ml.predict --model-version mbta-rf-v1.0 --local-root ./il14-ml-data

# 4. Rafraîchissement atomique de PostgreSQL
python -m grafana.refresh_serving --local-root ./il14-ml-data

# 5. Lancement des conteneurs
docker compose up -d postgres grafana
# Dashboard disponible sur http://localhost:3000 (admin / admin)
```
