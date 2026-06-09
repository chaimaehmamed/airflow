# TP 2B — Pipeline complet API → transformation → PostgreSQL

## Objectif

Construire un pipeline orchestré complet avec Apache Airflow : récupération API Open-Meteo, transformation, chargement dans PostgreSQL, traçabilité et paramétrage.

---

## Architecture du projet

```
tp2b/
├── docker-compose.yml          # Airflow + 2 bases PostgreSQL
├── .env
├── sql/
│   └── init.sql                # Création automatique des tables au démarrage
├── dags/
│   └── weather_full_pipeline.py
├── logs/
├── plugins/
└── captures/
```

### Schéma d'infrastructure

```
┌─────────────────────────────────────────────────────┐
│                    Docker Compose                    │
│                                                     │
│  ┌──────────────┐     ┌──────────────────────────┐  │
│  │ postgres-    │     │  Airflow                 │  │
│  │ airflow      │◄────│  webserver  :8082        │  │
│  │ (metadata)   │     │  scheduler               │  │
│  └──────────────┘     └──────────┬───────────────┘  │
│                                  │                  │
│  ┌──────────────┐                │ WEATHER_CONN_ID  │
│  │ postgres-    │◄───────────────┘                  │
│  │ weather      │  weather_data                     │
│  │ :5433        │  ingestion_log                    │
│  └──────────────┘                                   │
└─────────────────────────────────────────────────────┘
```

---

## Le DAG : `weather_full_pipeline`

### Schéma du pipeline

```
fetch_raw_weather → transform_to_table_schema → load_to_postgresql → log_ingestion_run
```

### Rôle de chaque tâche

| Tâche | Rôle |
|---|---|
| `fetch_raw_weather` | Appels HTTP vers Open-Meteo pour chaque ville paramétrée. Stocke les JSON bruts dans XCom sans modification. |
| `transform_to_table_schema` | Sélectionne les champs utiles, renomme avec unités, construit les lignes pour l'INSERT. |
| `load_to_postgresql` | INSERT dans `weather_data` avec `ON CONFLICT DO NOTHING` (idempotent). |
| `log_ingestion_run` | Écrit une ligne dans `ingestion_log` : dag_id, run_id, villes, nb lignes, durée, statut. |

---

## Paramètres du DAG (configurables au Trigger)

| Paramètre | Type | Défaut | Description |
|---|---|---|---|
| `cities` | array | `["Paris","Lyon","Marseille","Bordeaux"]` | Villes à ingérer |
| `forecast_days` | integer (1–7) | `1` | Nombre de jours de prévision |

Villes disponibles : Paris, Lyon, Marseille, Bordeaux, Lille, Nantes

---

## Schéma SQL

### Table `weather_data`

```sql
CREATE TABLE IF NOT EXISTS weather_data (
    id                      SERIAL PRIMARY KEY,
    city_name               VARCHAR(100)    NOT NULL,
    fetch_timestamp         TIMESTAMPTZ     NOT NULL,
    forecast_date           DATE            NOT NULL,
    temp_current_c          NUMERIC(5,1),
    windspeed_current_kmh   NUMERIC(5,1),
    weathercode             SMALLINT,
    temp_max_c              NUMERIC(5,1),
    temp_min_c              NUMERIC(5,1),
    precipitation_sum_mm    NUMERIC(6,1),
    sunrise_local           VARCHAR(25),
    sunset_local            VARCHAR(25),
    UNIQUE (city_name, forecast_date, fetch_timestamp)
);
```

### Table `ingestion_log`

```sql
CREATE TABLE IF NOT EXISTS ingestion_log (
    id              SERIAL PRIMARY KEY,
    dag_id          VARCHAR(200)    NOT NULL,
    run_id          VARCHAR(200)    NOT NULL,
    execution_date  TIMESTAMPTZ     NOT NULL,
    cities_ingested TEXT[],
    rows_loaded     INTEGER         NOT NULL DEFAULT 0,
    status          VARCHAR(20)     NOT NULL,
    duration_sec    NUMERIC(8,2),
    created_at      TIMESTAMPTZ     DEFAULT NOW()
);
```

---

## Lancer l'environnement

```powershell
cd tp2b
docker compose up -d
```

Interface Airflow → http://localhost:8082 — `admin` / `admin`

### Déclencher avec des paramètres personnalisés

Dans l'UI : bouton **▶ Trigger DAG w/ config** → modifier le JSON :

```json
{
  "cities": ["Paris", "Lille", "Nantes"],
  "forecast_days": 3
}
```

### Vérifier les données chargées dans PostgreSQL

```powershell
# Contenu de weather_data
docker exec tp2b-postgres-weather-1 psql -U weather -d weather -c "SELECT city_name, forecast_date, temp_current_c, temp_max_c, precipitation_sum_mm FROM weather_data ORDER BY city_name, forecast_date;"

# Log de traçabilité
docker exec tp2b-postgres-weather-1 psql -U weather -d weather -c "SELECT dag_id, cities_ingested, rows_loaded, status, duration_sec, created_at FROM ingestion_log;"
```

---

## Preuve d'exécution

### Interface Airflow — DAG déclenché

<img width="1905" height="903" alt="image" src="https://github.com/user-attachments/assets/e302a6b8-b553-4f5b-b5d4-d8a9a087a3f2" />
<img width="1910" height="980" alt="image" src="https://github.com/user-attachments/assets/0605a367-4185-47af-b1e7-375e1304f3f0" />



### Interface Airflow — Vue Graph (4 tâches en succès)

<img width="1582" height="735" alt="image" src="https://github.com/user-attachments/assets/44c52ee7-4766-4d05-82ab-5e91f50d2cbe" />


<img width="1881" height="973" alt="image" src="https://github.com/user-attachments/assets/69321549-6f41-41c4-8e8d-d831d792c17a" />





---

## Résultats réels — 2 exécutions (forecast_days=1 puis forecast_days=7)

### Contenu de `weather_data` (32 lignes au total)

```
 city_name | forecast_date | temp_current_c | temp_max_c | temp_min_c | precipitation_sum_mm | windspeed_current_kmh
-----------+---------------+----------------+------------+------------+----------------------+-----------------------
 Bordeaux  | 2026-06-09    |           20.3 |       21.1 |       13.5 |                  0.0 |                  12.0
 Bordeaux  | 2026-06-09    |           20.4 |       21.1 |       13.5 |                  0.0 |                  11.8
 Bordeaux  | 2026-06-10    |                |       20.5 |       12.0 |                  0.0 |
 Bordeaux  | 2026-06-11    |                |       22.4 |       12.3 |                  0.0 |
 Bordeaux  | 2026-06-12    |                |       27.8 |       11.4 |                  0.0 |
 Bordeaux  | 2026-06-13    |                |       34.9 |       17.0 |                  0.0 |
 Bordeaux  | 2026-06-14    |                |       36.6 |       19.2 |                  0.0 |
 Bordeaux  | 2026-06-15    |                |       33.8 |       20.6 |                  0.0 |
 Lyon      | 2026-06-09    |           20.7 |       20.9 |       17.1 |                  1.1 |                  10.9
 Lyon      | 2026-06-09    |           20.6 |       20.9 |       17.1 |                  1.1 |                  11.2
 Lyon      | 2026-06-10    |                |       21.4 |       14.1 |                  0.0 |
 Lyon      | 2026-06-11    |                |       22.8 |       13.8 |                  0.0 |
 Lyon      | 2026-06-12    |                |       25.2 |       12.3 |                  0.0 |
 Lyon      | 2026-06-13    |                |       31.0 |       17.5 |                  0.0 |
 Lyon      | 2026-06-14    |                |       31.8 |       15.9 |                  0.0 |
 Lyon      | 2026-06-15    |                |       33.4 |       17.3 |                  0.0 |
 Marseille | 2026-06-09    |           22.7 |       27.2 |       20.0 |                  0.0 |                  29.9
 Marseille | 2026-06-09    |           23.0 |       27.2 |       20.0 |                  0.0 |                  29.0
 Marseille | 2026-06-10    |                |       26.4 |       19.8 |                  0.0 |
 Marseille | 2026-06-11    |                |       27.6 |       19.4 |                  0.0 |
 Marseille | 2026-06-12    |                |       30.8 |       20.0 |                  0.0 |
 Marseille | 2026-06-13    |                |       29.1 |       20.0 |                  0.0 |
 Marseille | 2026-06-14    |                |       24.2 |       17.4 |                  0.0 |
 Marseille | 2026-06-15    |                |       23.4 |       18.5 |                  0.0 |
 Paris     | 2026-06-09    |           19.9 |       20.4 |       10.7 |                  1.3 |                  16.2
 Paris     | 2026-06-09    |           20.1 |       20.4 |       10.7 |                  0.2 |                  17.8
 Paris     | 2026-06-10    |                |       19.1 |       12.5 |                  0.9 |
 Paris     | 2026-06-11    |                |       18.4 |       10.6 |                  0.1 |
 Paris     | 2026-06-12    |                |       25.1 |       15.8 |                  0.0 |
 Paris     | 2026-06-13    |                |       27.2 |       14.1 |                  0.0 |
 Paris     | 2026-06-14    |                |       29.9 |       17.0 |                  0.0 |
 Paris     | 2026-06-15    |                |       32.4 |       17.8 |                  0.0 |
(32 rows)
```

> Les colonnes `temp_current_c` et `windspeed_current_kmh` sont renseignées uniquement pour le jour J (snapshot au moment du fetch). Les jours suivants ont ces champs à NULL — comportement attendu et voulu.

> Les 2 lignes pour le 2026-06-09 par ville correspondent aux 2 exécutions (fetch_timestamps différents) — la contrainte UNIQUE `(city_name, forecast_date, fetch_timestamp)` les distingue, démontrant l'idempotence du pipeline.

### Log de traçabilité `ingestion_log`

```
        dag_id         |         cities_ingested         | rows_loaded | status  | duration_sec |          created_at
-----------------------+---------------------------------+-------------+---------+--------------+-------------------------------
 weather_full_pipeline | {Paris,Lyon,Marseille,Bordeaux} |           4 | success |         0.16 | 2026-06-09 13:44:14+00
 weather_full_pipeline | {Paris,Lyon,Marseille,Bordeaux} |          28 | success |         0.17 | 2026-06-09 13:48:38+00
(2 rows)
```

| Run | forecast_days | Lignes insérées | Durée |
|-----|--------------|-----------------|-------|
| 1er run | 1 jour  | **4 lignes**  (4 villes × 1 jour) | 0.16s |
| 2ème run | 7 jours | **28 lignes** (4 villes × 7 jours) | 0.17s |
| **Total en base** | | **32 lignes** | |

---

## Fonctionnement détaillé

1. **`fetch_raw_weather`** lit la liste de villes depuis les `params` du DAG (pas de hardcode). Pour chaque ville, il construit dynamiquement l'URL Open-Meteo avec les coordonnées du référentiel `CITY_COORDS` et pousse les réponses JSON brutes dans XCom.

2. **`transform_to_table_schema`** lit les JSON bruts depuis XCom et produit une liste de lignes normalisées. Les données `current_weather` (snapshot instantané) ne sont attachées qu'au jour J (index 0) — les jours suivants ont ces champs à `NULL`.

3. **`load_to_postgresql`** se connecte à la base `weather` via `PostgresHook` (connexion `weather_db` injectée par la variable d'environnement `AIRFLOW_CONN_WEATHER_DB`). L'INSERT utilise `ON CONFLICT DO NOTHING` : rejouer le DAG ne crée pas de doublons.

4. **`log_ingestion_run`** écrit une ligne dans `ingestion_log` avec le `dag_id`, le `run_id`, la liste des villes ingérées, le nombre de lignes insérées et la durée totale — ce qui permet d'auditer chaque exécution.
