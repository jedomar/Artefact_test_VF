# Pipeline Chicago Taxi Trips — Airflow + PySpark + Docker Compose

Pipeline de données en architecture médaillon (bronze → silver → gold), orchestré par Airflow, traité avec PySpark. Tout tourne en local avec Docker Compose.

## Architecture

```
API SODA (Chicago Taxi Trips)
        │  tâche download_data
        ▼
 data/landing/*.csv
        │  tâche bronze   : CSV brut → Parquet partitionné par mois
        ▼
 data/lake/bronze
        │  tâche silver   : typage, dédoublonnage, contrôles qualité
        ▼
 data/lake/silver  (+ taxi_trips_rejected : lignes rejetées avec la raison)
        │  tâche gold     : agrégats métier pour la BI
        ▼
 data/lake/gold  (daily_kpis, top_pickup_zones)
        │  tâche archive_file : CSV déplacé dans data/archive/
        ▼
 data/archive/
```

DAG Airflow "DAG_GLOBAL" :
"download_data → bronze → silver → gold → archive_file"

## Composant

 Airflow 2.9 (LocalExecutor) : Orchestration du DAG |
 PySpark 3.5 (mode `local[*]`) : Traitement, exécuté dans le conteneur Airflow |
 Postgres 15 : Base de métadonnées d'Airflow |
 Parquet : Format de stockage adapte pour big data


## Lancer le pipeline ==> bash

# 1. Construire et démarrer la stack (premier build : 3 à 5 minutes)
docker compose up -d --build

# 2. Vérifier que les services tournent
docker compose ps

# 3. Déclencher le DAG
docker compose exec airflow-scheduler airflow dags trigger DAG_GLOBAL


Le DAG peut aussi être lancé depuis l'interface : http://localhost:8080 ('admin' / 'admin'), bouton ▶ à droite de 'DAG_GLOBAL'.


## Données

==> Source : [Chicago Taxi Trips 2013-2023](https://data.cityofchicago.org/Transportation/Taxi-Trips-2013-2023-/wrvz-psew).
- Le fichier complet fait plusieurs dizaines de Go : le DAG ne télécharge qu'une tranche, en filtrant sur `trip_start_timestamp` et en paginant par 50 000 lignes (tri déterministe).
- Période par défaut : du 2023-01-01 au 2023-01-08, 200 000 lignes maximum** (environ 35 Mo).



## Détail des couches

# Bronze :
 CSV lu tel quel (tout en string), ajout de `_ingested_at`, `_source_file`, partitionner par mois (`trip_month`)
# Silver : 
Typage (timestamps, entiers, décimaux), dédoublonnage sur `trip_id`, colonnes 
# Silver rejets : 
Lignes invalides dans `silver/taxi_trips_rejected` avec la colonne 'reject_reason'
# Gold : 
'daily_kpis' :nombre de trajets, revenus, durée moyenne, distance moyenne par jour 'top_pickup_zones': top 10 des zones de prise en charge
'company_stats' :top 10 des compagnies par revenu
'top_routes' :top 10 des trajets zone de départ -> zone d'arrivée

# mode d'ecreture d output : parquet,csv
Les jobs écrasent par partition : relancer le DAG ne crée pas de doublons.


## Arrêter / réinitialiser

docker compose down        # arrête la stack
docker compose down -v     # arrête et supprime aussi la base Airflow
rm -rf data/lake/* data/archive/*   # vide le datalake et l'archive


## Structure du projet

```
├── docker-compose.yml        # Postgres + Airflow (init, webserver, scheduler)
├── Dockerfile                # Airflow + Java 17 + PySpark
├── dags/
│   └── globaldag.py          # DAG : download → bronze → silver → gold → archive
├── jobs/
│   ├── common.py             # config Spark et chemins du datalake
│   ├── download_taxi.py      # téléchargement via l'API SODA
│   ├── bronze.py
│   ├── silver.py
│   └── gold.py
└── data/
    ├── landing/              # CSV téléchargé
    ├── lake/{bronze,silver,gold}/
    └── archive/              # CSV traités
```

## les axes d amelioration 
       # separer Airflow et spark dans des conteneurs distincts :
              actuellement un seul conteneur pour executer Airflow et spark, c est prqtique pour un envirennement de demonstration mais ce n'est pas une architecture recommandee pour un env de prod
       
       # standariser l ingestion des donnees :
              l objectif serait de le rendre generique afin qu'il puisse integrer plusieurs types de source de format
       
       # introduire un veritable Data werehouse :
              on peut aller plus loin en ajoutant un entropot de donnees relationnel comme SQL SERVER pour centraliser les donnees preperes dans la couche GOLD


