"""
GoodAir — Azure Function 2 : TRANSFORMATION Bronze → Silver
============================================================
ADLS Bronze (JSON bruts) → ADLS Silver (Parquet nettoyés)

- Déclenché par ADF après l'extraction
- Lit les JSON Bronze de l'heure courante
- Nettoyage : valeurs invalides → NULL
- Normalisation des timestamps en UTC
- Gestion des polluants dynamiques
- Déduplication
- Écriture Parquet sur ADLS Silver
- Contrainte 3.5 : validation qualité des données
"""

import azure.functions as func
import logging
import os
import json
import io
from datetime import datetime, timezone
from azure.storage.blob import BlobServiceClient
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

app = func.FunctionApp()
log = logging.getLogger("goodair_transformation")

# ── Config ────────────────────────────────────────────────────────────────────
STORAGE_CONN     = os.environ["AZURE_STORAGE_CONNECTION_STRING"]
BRONZE_CONTAINER = "bronze"
SILVER_CONTAINER = "silver"

# ── Plages de validation (contrainte 3.5) ─────────────────────────────────────
PLAGES = {
    "aqi":         (0,   500),
    "pm25":        (0,   500),
    "pm10":        (0,   600),
    "no2":         (0,  2000),
    "o3":          (0,   500),
    "co":          (0, 50000),
    "so2":         (0,  1000),
    "temperature": (-60,  60),
    "humidite":    (0,   100),
    "pression":    (870, 1084),
    "vent":        (0,   200),
    "aqi_owm":     (1,     5),
    "pm2_5":       (0,   500),
    "nh3":         (0,   200),
    "uvi":         (0,    20),
}

def clean(nom: str, val, ville: str = "") -> float | None:
    """Valide et nettoie une valeur selon les plages définies."""
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if f != f:  # NaN
        return None
    plage = PLAGES.get(nom)
    if plage and not (plage[0] <= f <= plage[1]):
        log.warning(f"[NETTOYAGE] {ville} — {nom}={f} hors plage {plage} → NULL")
        return None
    return f


# ── Helpers ADLS ──────────────────────────────────────────────────────────────
def get_blob_client():
    return BlobServiceClient.from_connection_string(STORAGE_CONN)

def list_bronze_files(blob_client, source: str, ts: datetime) -> list:
    """Liste les fichiers Bronze de l'heure courante."""
    prefix = f"{source}/{ts.year}/{ts.month:02d}/{ts.day:02d}/{ts.hour:02d}/"
    container = blob_client.get_container_client(BRONZE_CONTAINER)
    return [b.name for b in container.list_blobs(name_starts_with=prefix)]

def read_bronze_json(blob_client, path: str) -> dict | None:
    """Lit un fichier JSON depuis Bronze."""
    try:
        container = blob_client.get_container_client(BRONZE_CONTAINER)
        blob = container.download_blob(path)
        return json.loads(blob.readall())
    except Exception as e:
        log.error(f"Erreur lecture Bronze {path}: {e}")
        return None

def save_silver_parquet(blob_client, source: str, ts: datetime, df: pd.DataFrame):
    """Sauvegarde DataFrame en Parquet sur Silver avec partitionnement temporel."""
    path = (
        f"{source}/"
        f"{ts.year}/{ts.month:02d}/{ts.day:02d}/{ts.hour:02d}/"
        f"data.parquet"
    )
    table = pa.Table.from_pandas(df)
    buf = io.BytesIO()
    pq.write_table(table, buf)
    buf.seek(0)
    container = blob_client.get_container_client(SILVER_CONTAINER)
    container.upload_blob(name=path, data=buf.read(), overwrite=True)
    log.info(f"  ✓ Silver sauvegardé : {path} ({len(df)} lignes)")


# ── Transformation AQICN ──────────────────────────────────────────────────────
def transform_aqicn(blob_client, ts: datetime):
    """
    Bronze → Silver pour AQICN.
    Extrait et nettoie toutes les données disponibles.
    """
    files = list_bronze_files(blob_client, "aqicn", ts)
    if not files:
        log.warning("[AQICN] Aucun fichier Bronze trouvé")
        return

    rows = []
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue

        meta = payload.get("meta", {})
        d    = payload.get("data", {})
        iaqi = d.get("iaqi", {})
        def v(k): return iaqi.get(k, {}).get("v")

        ville = meta.get("ville_nom", "")

        # Timestamp mesure locale → UTC
        mesure_le = None
        ts_raw = d.get("time", {}).get("s")
        if ts_raw:
            try:
                mesure_le = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                pass

        # Coordonnées exactes de la station
        geo = d.get("city", {}).get("geo", [None, None])
        station_lat = float(geo[0]) if geo[0] is not None else None
        station_lon = float(geo[1]) if geo[1] is not None else None

        # Prévisions forecast
        forecast = d.get("forecast", {}).get("daily", {})

        row = {
            # Métadonnées
            "collecte_utc":      meta.get("collecte_utc"),
            "ville_nom":         ville,
            "ville_slug":        meta.get("ville_slug"),

            # Identifiants station
            "station_idx":       d.get("idx"),
            "station_nom":       d.get("city", {}).get("name"),
            "station_url":       d.get("city", {}).get("url"),
            "station_lat":       station_lat,
            "station_lon":       station_lon,
            "station_timezone":  d.get("time", {}).get("tz"),
            "mesure_le":         mesure_le,
            "mesure_timestamp":  d.get("time", {}).get("v"),

            # AQI et polluants
            "aqi_global":        clean("aqi",         d.get("aqi"),  ville),
            "polluant_dominant": d.get("dominentpol"),
            "pm25":              clean("pm25",        v("pm25"),     ville),
            "pm10":              clean("pm10",        v("pm10"),     ville),
            "no2":               clean("no2",         v("no2"),      ville),
            "o3":                clean("o3",          v("o3"),       ville),
            "co":                clean("co",          v("co"),       ville),
            "so2":               clean("so2",         v("so2"),      ville),
            "temperature":       clean("temperature", v("t"),        ville),
            "humidite":          clean("humidite",    v("h"),        ville),
            "pression":          clean("pression",    v("p"),        ville),
            "vent":              clean("vent",        v("w"),        ville),

            # Attributions (sources EPA)
            "attributions":      json.dumps(d.get("attributions", []), ensure_ascii=False),

            # Prévisions forecast (JSON)
            "forecast_pm25":     json.dumps(forecast.get("pm25", []), ensure_ascii=False),
            "forecast_pm10":     json.dumps(forecast.get("pm10", []), ensure_ascii=False),
            "forecast_o3":       json.dumps(forecast.get("o3",   []), ensure_ascii=False),
            "forecast_uvi":      json.dumps(forecast.get("uvi",  []), ensure_ascii=False),
        }
        rows.append(row)

    if rows:
        df = pd.DataFrame(rows).drop_duplicates(subset=["ville_slug", "mesure_le"])
        save_silver_parquet(blob_client, "aqicn", ts, df)
        log.info(f"[AQICN] {len(df)} lignes transformées")


# ── Transformation OWM Météo ──────────────────────────────────────────────────
def transform_owm_weather(blob_client, ts: datetime):
    """Bronze → Silver pour OWM Météo."""
    files = list_bronze_files(blob_client, "owm_weather", ts)
    if not files:
        log.warning("[OWM_WEATHER] Aucun fichier Bronze trouvé")
        return

    rows = []
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue

        meta = payload.get("meta", {})
        d    = payload.get("data", {})
        ville = meta.get("ville_nom", "")

        m  = d.get("main", {})
        w  = d.get("wind", {})
        cl = d.get("clouds", {})
        wx = d.get("weather", [{}])[0]

        mesure_le = None
        if d.get("dt"):
            mesure_le = datetime.fromtimestamp(d["dt"], tz=timezone.utc).replace(tzinfo=None)

        row = {
            "collecte_utc":          meta.get("collecte_utc"),
            "ville_nom":             ville,
            "ville_slug":            meta.get("ville_slug"),
            "mesure_le":             mesure_le,
            "temperature":           clean("temperature", m.get("temp"),       ville),
            "temperature_ressentie": clean("temperature", m.get("feels_like"), ville),
            "temp_min":              clean("temperature", m.get("temp_min"),   ville),
            "temp_max":              clean("temperature", m.get("temp_max"),   ville),
            "pression_hpa":          clean("pression",    m.get("pressure"),   ville),
            "humidite_pct":          clean("humidite",    m.get("humidity"),   ville),
            "vitesse_vent":          clean("vent",        w.get("speed"),      ville),
            "direction_vent":        w.get("deg"),
            "couverture_nuages":     cl.get("all"),
            "visibilite_m":          d.get("visibility"),
            "condition_code":        wx.get("id"),
            "condition_libelle":     wx.get("main"),
            "condition_desc":        wx.get("description"),
        }
        rows.append(row)

    if rows:
        df = pd.DataFrame(rows).drop_duplicates(subset=["ville_slug", "mesure_le"])
        save_silver_parquet(blob_client, "owm_weather", ts, df)
        log.info(f"[OWM_WEATHER] {len(df)} lignes transformées")


# ── Transformation OWM Pollution ──────────────────────────────────────────────
def transform_owm_pollution(blob_client, ts: datetime):
    """Bronze → Silver pour OWM Pollution."""
    files = list_bronze_files(blob_client, "owm_pollution", ts)
    if not files:
        log.warning("[OWM_POLLUTION] Aucun fichier Bronze trouvé")
        return

    rows = []
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue

        meta = payload.get("meta", {})
        d    = payload.get("data", {})
        ville = meta.get("ville_nom", "")
        comp = d.get("components", {})

        mesure_le = None
        if d.get("dt"):
            mesure_le = datetime.fromtimestamp(d["dt"], tz=timezone.utc).replace(tzinfo=None)

        row = {
            "collecte_utc": meta.get("collecte_utc"),
            "ville_nom":    ville,
            "ville_slug":   meta.get("ville_slug"),
            "mesure_le":    mesure_le,
            "aqi_owm":      clean("aqi_owm", d.get("main", {}).get("aqi"), ville),
            "co":           clean("co",      comp.get("co"),                ville),
            "no":           comp.get("no"),
            "no2":          clean("no2",     comp.get("no2"),               ville),
            "o3":           clean("o3",      comp.get("o3"),                ville),
            "so2":          clean("so2",     comp.get("so2"),               ville),
            "pm2_5":        clean("pm2_5",   comp.get("pm2_5"),             ville),
            "pm10":         clean("pm10",    comp.get("pm10"),              ville),
            "nh3":          clean("nh3",     comp.get("nh3"),               ville),
        }
        rows.append(row)

    if rows:
        df = pd.DataFrame(rows).drop_duplicates(subset=["ville_slug", "mesure_le"])
        save_silver_parquet(blob_client, "owm_pollution", ts, df)
        log.info(f"[OWM_POLLUTION] {len(df)} lignes transformées")


# ── Timer Trigger — déclenché par ADF après extraction ───────────────────────
@app.timer_trigger(
    schedule="0 15 * * * *",  # 15 min après extraction
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=False
)
def goodair_transformation(myTimer: func.TimerRequest) -> None:
    ts = datetime.now(timezone.utc)
    log.info("=" * 60)
    log.info(f"GoodAir TRANSFORMATION Bronze→Silver — {ts.isoformat()}")

    blob_client = get_blob_client()

    try:
        transform_aqicn(blob_client, ts)
        transform_owm_weather(blob_client, ts)
        transform_owm_pollution(blob_client, ts)
        log.info("TRANSFORMATION terminée — Silver OK")
    except Exception as e:
        log.critical(f"ALERTE PIPELINE TRANSFORMATION : {e}")

    log.info("=" * 60)