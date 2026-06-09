-- ============================================================
-- TP 2B — Initialisation de la base weather
-- ============================================================

-- Table principale : une ligne par ville par jour d'ingestion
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

-- Table de suivi : une ligne par exécution du DAG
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
