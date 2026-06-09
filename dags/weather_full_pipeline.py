"""
TP 2B — Pipeline complet : Open-Meteo → transformation → PostgreSQL + log

Pipeline :
  fetch_raw_weather → transform_to_table_schema → load_to_postgresql → log_ingestion_run

Paramétrable au déclenchement (DAG Params) :
  - cities        : liste de villes à ingérer
  - forecast_days : nombre de jours de prévision (1 à 7)

Connexion PostgreSQL : AIRFLOW_CONN_WEATHER_DB (définie dans docker-compose)
"""

from datetime import datetime, timezone
import requests

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook

# --------------------------------------------------------------------- #
# Constantes                                                              #
# --------------------------------------------------------------------- #

WEATHER_CONN_ID = "weather_db"

DAILY_FIELDS = "temperature_2m_max,temperature_2m_min,precipitation_sum,sunrise,sunset"

# Référentiel des villes disponibles — évite le hardcode dans le DAG
CITY_COORDS = {
    "Paris":     {"latitude": 48.8566,  "longitude":  2.3522},
    "Lyon":      {"latitude": 45.7640,  "longitude":  4.8357},
    "Marseille": {"latitude": 43.2965,  "longitude":  5.3698},
    "Bordeaux":  {"latitude": 44.8378,  "longitude": -0.5792},
    "Lille":     {"latitude": 50.6292,  "longitude":  3.0573},
    "Nantes":    {"latitude": 47.2184,  "longitude": -1.5536},
}

# --------------------------------------------------------------------- #
# Tâche 1 — Récupération brute                                           #
# --------------------------------------------------------------------- #

def fetch_raw_weather(**context):
    """
    Appels HTTP vers Open-Meteo pour chaque ville demandée.
    Stocke les JSON bruts dans XCom — aucune transformation ici.
    """
    cities       = context["params"]["cities"]
    forecast_days = context["params"]["forecast_days"]
    raw_responses = {}

    for city in cities:
        if city not in CITY_COORDS:
            raise ValueError(f"Ville inconnue : '{city}'. Villes disponibles : {list(CITY_COORDS)}")

        coords = CITY_COORDS[city]
        url = (
            "https://api.open-meteo.com/v1/forecast"
            f"?latitude={coords['latitude']}"
            f"&longitude={coords['longitude']}"
            "&current_weather=true"
            f"&daily={DAILY_FIELDS}"
            "&timezone=auto"
            f"&forecast_days={forecast_days}"
        )
        resp = requests.get(url, timeout=10)
        resp.raise_for_status()
        raw_responses[city] = resp.json()
        print(f"[fetch] {city} — HTTP {resp.status_code} OK")

    context["ti"].xcom_push(key="raw_responses", value=raw_responses)
    print(f"[fetch] {len(raw_responses)} ville(s) récupérée(s).")


# --------------------------------------------------------------------- #
# Tâche 2 — Transformation vers schéma table                             #
# --------------------------------------------------------------------- #

def transform_to_table_schema(**context):
    """
    Sélectionne et renomme les champs utiles.
    Produit une liste de lignes prêtes pour l'INSERT PostgreSQL.
    current_weather s'applique uniquement au jour J (index 0).
    """
    raw_responses = context["ti"].xcom_pull(key="raw_responses", task_ids="fetch_raw_weather")
    fetch_ts = context["ts"]
    rows = []

    for city_name, data in raw_responses.items():
        current = data["current_weather"]
        daily   = data["daily"]

        for i, date in enumerate(daily["time"]):
            row = {
                "city_name":             city_name,
                "fetch_timestamp":       fetch_ts,
                "forecast_date":         date,
                # Snapshot actuel uniquement pour le jour J
                "temp_current_c":        current["temperature"] if i == 0 else None,
                "windspeed_current_kmh": current["windspeed"]   if i == 0 else None,
                "weathercode":           current["weathercode"] if i == 0 else None,
                # Agrégats journaliers
                "temp_max_c":            daily["temperature_2m_max"][i],
                "temp_min_c":            daily["temperature_2m_min"][i],
                "precipitation_sum_mm":  daily["precipitation_sum"][i],
                "sunrise_local":         daily["sunrise"][i],
                "sunset_local":          daily["sunset"][i],
            }
            rows.append(row)

    context["ti"].xcom_push(key="prepared_rows", value=rows)
    print(f"[transform] {len(rows)} ligne(s) préparée(s).")


# --------------------------------------------------------------------- #
# Tâche 3 — Chargement PostgreSQL                                        #
# --------------------------------------------------------------------- #

def load_to_postgresql(**context):
    """
    INSERT des lignes transformées dans la table weather_data.
    ON CONFLICT DO NOTHING : idempotent, un re-run ne crée pas de doublons.
    """
    rows = context["ti"].xcom_pull(key="prepared_rows", task_ids="transform_to_table_schema")

    hook   = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)
    conn   = hook.get_conn()
    cursor = conn.cursor()

    insert_sql = """
        INSERT INTO weather_data (
            city_name, fetch_timestamp, forecast_date,
            temp_current_c, windspeed_current_kmh, weathercode,
            temp_max_c, temp_min_c, precipitation_sum_mm,
            sunrise_local, sunset_local
        ) VALUES (
            %(city_name)s, %(fetch_timestamp)s, %(forecast_date)s,
            %(temp_current_c)s, %(windspeed_current_kmh)s, %(weathercode)s,
            %(temp_max_c)s, %(temp_min_c)s, %(precipitation_sum_mm)s,
            %(sunrise_local)s, %(sunset_local)s
        )
        ON CONFLICT (city_name, forecast_date, fetch_timestamp) DO NOTHING;
    """

    cursor.executemany(insert_sql, rows)
    conn.commit()
    cursor.close()
    conn.close()

    context["ti"].xcom_push(key="rows_loaded", value=len(rows))
    print(f"[load] {len(rows)} ligne(s) insérée(s) dans weather_data.")


# --------------------------------------------------------------------- #
# Tâche 4 — Log de traçabilité                                           #
# --------------------------------------------------------------------- #

def log_ingestion_run(**context):
    """
    Écrit une ligne dans ingestion_log pour tracer chaque exécution :
    dag_id, run_id, villes ingérées, nombre de lignes, durée, statut.
    """
    rows_loaded = context["ti"].xcom_pull(key="rows_loaded", task_ids="load_to_postgresql")
    cities      = context["params"]["cities"]

    start    = context["ti"].start_date
    end      = datetime.now(timezone.utc)
    duration = round((end - start).total_seconds(), 2) if start else None

    hook   = PostgresHook(postgres_conn_id=WEATHER_CONN_ID)
    conn   = hook.get_conn()
    cursor = conn.cursor()

    cursor.execute("""
        INSERT INTO ingestion_log
            (dag_id, run_id, execution_date, cities_ingested, rows_loaded, status, duration_sec)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
    """, (
        context["dag"].dag_id,
        context["run_id"],
        context["ts"],
        cities,
        rows_loaded or 0,
        "success",
        duration,
    ))

    conn.commit()
    cursor.close()
    conn.close()

    print(f"[log] Ingestion tracée — {rows_loaded} ligne(s), {len(cities)} ville(s), durée {duration}s")


# --------------------------------------------------------------------- #
# Définition du DAG                                                       #
# --------------------------------------------------------------------- #

with DAG(
    dag_id="weather_full_pipeline",
    description="Pipeline complet Open-Meteo → transform → PostgreSQL + log de traçabilité",
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["meteo", "postgresql", "pipeline", "tp2b"],
    params={
        "cities": Param(
            default=["Paris", "Lyon", "Marseille", "Bordeaux"],
            type="array",
            description="Villes à ingérer (disponibles : Paris, Lyon, Marseille, Bordeaux, Lille, Nantes)",
        ),
        "forecast_days": Param(
            default=1,
            type="integer",
            minimum=1,
            maximum=7,
            description="Nombre de jours de prévision (1 à 7)",
        ),
    },
) as dag:

    fetch     = PythonOperator(task_id="fetch_raw_weather",        python_callable=fetch_raw_weather)
    transform = PythonOperator(task_id="transform_to_table_schema", python_callable=transform_to_table_schema)
    load      = PythonOperator(task_id="load_to_postgresql",        python_callable=load_to_postgresql)
    log       = PythonOperator(task_id="log_ingestion_run",         python_callable=log_ingestion_run)

    fetch >> transform >> load >> log
