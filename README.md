# Projet Big Data — Analyse des retards de vols

## Auteurs
- SOLIMAN Karim
- BOUHRIZ EL BOUHLALI Yasmina

## Prérequis
- Accès au cluster Onyxia (namespace et stockage objet S3 `s3://`).
- Service `vscode-pyspark` (Python 3, PySpark, DuckDB, pandas) et dépôt Git public cloné.
- Identifiants S3 temporaires actifs dans l'environnement (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`, `KUBERNETES_NAMESPACE`).

## Dataset
- **Nom :** `flights.csv` (données de vols 2013 issues de `nycflights13` avec colonne `name`, 21 colonnes : `id`, `year`, `month`, `day`, `dep_time`, `sched_dep_time`, `dep_delay`, `arr_time`, `sched_arr_time`, `arr_delay`, `carrier`, `flight`, `tailnum`, `origin`, `dest`, `air_time`, `distance`, `hour`, `minute`, `time_hour`, `name` ; sous-échantillon de 18 000 lignes sur 336 776 généré via `src/reduce_flights.py`, `seed=42`).
- **URL :** https://www.kaggle.com/code/radarabadi/air-trafic-management/input
- **Licence :** CC0 / domaine public (jeu dérivé du package R `nycflights13` ; non re-précisée sur l'extrait conservé).
- **Date de téléchargement :** `2026-11-24`
- **Taille brute retenue :** `2,20 Mo` (`2 308 460` octets — conforme à l'intervalle 1 Mo – 5 Mo).

## Problématique
Comment varient le retard moyen à l'arrivée (`arr_delay`) et la part des vols en retard de plus de 15 minutes selon l'aéroport d'origine (`origin`) et la compagnie aérienne (`carrier` / `name`) ? Quelles lignes incomplètes ou aberrantes doivent être écartées en quarantaine ou signalées avant l'agrégation analytique ? Quels écarts de performance observe-t-on entre pandas, DuckDB et PySpark sur la même agrégation ?

## Chemins S3
**Bucket :** `user-y-bouhrizelbouhlali-ece` (ou `$KUBERNETES_NAMESPACE` selon l'utilisateur)

| Couche | Chemin |
|---|---|
| Raw (Bronze) | `s3://<bucket>/flights/flights_sample_3mb.csv` |
| Silver | `s3://<bucket>/flights_silver/` (Parquet) |
| Quarantaine | `s3://<bucket>/flights_quarantine/` (Parquet) |
| Rapport qualité | `s3://<bucket>/flights_quality/` (CSV) |
| Gold (final) | `s3://<bucket>/flights_gold/` (Parquet : `delay_by_origin_carrier/`, `delay_by_month/`) |

## Procédure de reproduction
```bash
# 1. Dans Onyxia : lancer vscode-pyspark, puis cloner le dépôt
git clone [https://github.com/Yas4Bou/bigdata_project_flights.git](https://github.com/Yas4Bou/bigdata_project_flights.git) && cd bigdata_project_flights

# 2. (Optionnel) Régénérer l'échantillon depuis flights.csv
python3 src/reduce_flights.py --input flights.csv --output data/flights_sample_3mb.csv

# 3. Raw -> S3
aws s3 cp data/flights_sample_3mb.csv s3://$KUBERNETES_NAMESPACE/flights/

# 4. Bronze -> Silver (PySpark) : Parquet + quarantaine + rapport qualité
python3 src/pipeline_silver.py

# 5. Silver -> Gold (DuckDB SQL) : agrégations finales sur S3
python3 src/pipeline_gold.py

# 6. Vérification indépendante (pandas)
python3 src/verify_gold.py

# 7. Benchmark comparatif (pandas vs DuckDB vs PySpark)
python3 src/bench.py
