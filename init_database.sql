-- ============================================================
-- GoodAir — Initialisation complète de la base PostgreSQL
-- À exécuter UNE SEULE FOIS sur goodairdb
-- ============================================================

-- 1. Table des villes
CREATE TABLE IF NOT EXISTS ville (
    id         SERIAL PRIMARY KEY,
    nom        VARCHAR NOT NULL,
    slug_aqicn VARCHAR NOT NULL UNIQUE,
    latitude   NUMERIC NOT NULL,
    longitude  NUMERIC NOT NULL,
    actif      BOOLEAN NOT NULL DEFAULT true
);

-- 2. Table mesures AQICN (Silver) — toutes les données disponibles
CREATE TABLE IF NOT EXISTS mesure_air_aqicn (
    id                BIGSERIAL PRIMARY KEY,
    ville_id          INTEGER REFERENCES ville(id),
    collecte_le       TIMESTAMP NOT NULL,
    mesure_le         TIMESTAMP,
    station_timezone  VARCHAR,
    aqi_global        SMALLINT,
    pm25              NUMERIC,
    pm10              NUMERIC,
    no2               NUMERIC,
    o3                NUMERIC,
    co                NUMERIC,
    so2               NUMERIC,
    temperature       NUMERIC,
    humidite          NUMERIC,
    pression          NUMERIC,
    vent              NUMERIC,
    polluant_dominant VARCHAR,
    station_nom       VARCHAR,
    station_url       VARCHAR,
    station_idx       INTEGER,
    attributions      TEXT
);

-- 3. Table prévisions AQICN forecast (Silver) — NOUVELLE
CREATE TABLE IF NOT EXISTS forecast_aqicn (
    id          BIGSERIAL PRIMARY KEY,
    ville_id    INTEGER REFERENCES ville(id),
    collecte_le TIMESTAMP NOT NULL,
    jour        DATE NOT NULL,
    polluant    VARCHAR NOT NULL,
    valeur_avg  NUMERIC,
    valeur_min  NUMERIC,
    valeur_max  NUMERIC,
    UNIQUE (ville_id, collecte_le, jour, polluant)
);

-- 4. Table météo OWM (Silver)
CREATE TABLE IF NOT EXISTS mesure_meteo (
    id                    BIGSERIAL PRIMARY KEY,
    ville_id              INTEGER REFERENCES ville(id),
    collecte_le           TIMESTAMP NOT NULL,
    mesure_le             TIMESTAMP,
    temperature           NUMERIC,
    temperature_ressentie NUMERIC,
    temp_min              NUMERIC,
    temp_max              NUMERIC,
    pression_hpa          SMALLINT,
    humidite_pct          SMALLINT,
    vitesse_vent          NUMERIC,
    direction_vent        SMALLINT,
    couverture_nuages     SMALLINT,
    visibilite_m          INTEGER,
    condition_code        SMALLINT,
    condition_libelle     VARCHAR,
    condition_desc        VARCHAR
);

-- 5. Table pollution OWM (Silver)
CREATE TABLE IF NOT EXISTS mesure_pollution_owm (
    id          BIGSERIAL PRIMARY KEY,
    ville_id    INTEGER REFERENCES ville(id),
    collecte_le TIMESTAMP NOT NULL,
    mesure_le   TIMESTAMP,
    aqi_owm     SMALLINT,
    co          NUMERIC,
    no          NUMERIC,
    no2         NUMERIC,
    o3          NUMERIC,
    so2         NUMERIC,
    pm2_5       NUMERIC,
    pm10        NUMERIC,
    nh3         NUMERIC
);

-- 6. Table Bronze — JSON bruts
CREATE TABLE IF NOT EXISTS raw_data (
    id          BIGSERIAL PRIMARY KEY,
    source      VARCHAR NOT NULL,
    ville_id    INTEGER REFERENCES ville(id),
    ville_slug  VARCHAR NOT NULL,
    collecte_le TIMESTAMP NOT NULL DEFAULT now(),
    payload     JSONB NOT NULL,
    statut      VARCHAR NOT NULL DEFAULT 'RAW'
);
CREATE INDEX IF NOT EXISTS idx_raw_payload ON raw_data USING gin(payload);

-- 7. Table logs pipeline
CREATE TABLE IF NOT EXISTS pipeline_log (
    id              BIGSERIAL PRIMARY KEY,
    execute_le      TIMESTAMP NOT NULL DEFAULT now(),
    source          VARCHAR NOT NULL,
    statut          VARCHAR NOT NULL,
    nb_villes       SMALLINT,
    nb_mesures      INTEGER,
    duree_secondes  NUMERIC,
    message_erreur  TEXT
);

-- 8. Rôles sécurité RGPD
CREATE ROLE IF NOT EXISTS chercheur WITH LOGIN PASSWORD 'Chercheur_GoodAir_2026!';
GRANT CONNECT ON DATABASE goodairdb TO chercheur;
GRANT USAGE ON SCHEMA public TO chercheur;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO chercheur;

CREATE ROLE IF NOT EXISTS goodair_etl WITH LOGIN PASSWORD 'ETL_GoodAir_2026!';
GRANT CONNECT ON DATABASE goodairdb TO goodair_etl;
GRANT USAGE ON SCHEMA public TO goodair_etl;
GRANT SELECT ON TABLE ville TO goodair_etl;
GRANT INSERT ON TABLE mesure_air_aqicn, forecast_aqicn, mesure_meteo,
    mesure_pollution_owm, raw_data, pipeline_log TO goodair_etl;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO goodair_etl;

SELECT 'Base GoodAir initialisée avec succès !' AS message;