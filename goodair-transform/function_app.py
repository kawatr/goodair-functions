"""
GoodAir — Azure Function : TRANSFORMATION Bronze → Silver + PostgreSQL
=======================================================================
Lit JSON Bronze → nettoie → écrit JSON Silver + insère dans PostgreSQL
Déclenché à H:15 toutes les heures
"""

import azure.functions as func
import logging
import os
import json
import psycopg2
from datetime import datetime, timezone
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp()
log = logging.getLogger("goodair_transform")

STORAGE_CONN     = os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "")
BRONZE_CONTAINER = "bronze"
SILVER_CONTAINER = "silver"
PG_HOST          = os.environ.get("POSTGRES_HOST", "")
PG_DB            = os.environ.get("POSTGRES_DB", "goodairdb")
PG_USER          = os.environ.get("POSTGRES_USER", "goodairadmin")
PG_PASS          = os.environ.get("POSTGRES_PASSWORD", "")
PG_PORT          = int(os.environ.get("POSTGRES_PORT", "5432"))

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
}

VILLES = {
    "paris": 1, "lyon": 2, "marseille": 3, "toulouse": 4, "bordeaux": 5,
    "lille": 6, "strasbourg": 7, "nice": 8, "nantes": 9, "grenoble": 10,
    "rennes": 11, "reims": 12, "le-havre": 13, "saint-etienne": 14, "toulon": 15,
    "angers": 16, "dijon": 17, "brest": 18, "nimes": 19, "aix-en-provence": 20,
    "clermont-ferrand": 21, "tours": 22, "amiens": 23, "metz": 24, "montpellier": 25,
    "rouen": 26, "caen": 27, "nancy": 28, "perpignan": 29, "orleans": 30,
}

def clean(nom, val, ville=""):
    if val is None:
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    if f != f:
        return None
    plage = PLAGES.get(nom)
    if plage and not (plage[0] <= f <= plage[1]):
        log.warning(f"[NETTOYAGE] {ville} — {nom}={f} hors plage {plage} → NULL")
        return None
    return f

def get_blob_client():
    return BlobServiceClient.from_connection_string(STORAGE_CONN)

def get_pg_conn():
    return psycopg2.connect(
        host=PG_HOST, dbname=PG_DB, user=PG_USER,
        password=PG_PASS, port=PG_PORT, sslmode="require"
    )

def list_bronze_files(blob_client, source, ts):
    prefix = f"{source}/{ts.year}/{ts.month:02d}/{ts.day:02d}/{ts.hour:02d}/"
    container = blob_client.get_container_client(BRONZE_CONTAINER)
    return [b.name for b in container.list_blobs(name_starts_with=prefix)]

def read_bronze_json(blob_client, path):
    try:
        container = blob_client.get_container_client(BRONZE_CONTAINER)
        blob = container.download_blob(path)
        return json.loads(blob.readall())
    except Exception as e:
        log.error(f"Erreur lecture Bronze {path}: {e}")
        return None

def save_silver_json(blob_client, source, ts, rows):
    path = f"{source}/{ts.year}/{ts.month:02d}/{ts.day:02d}/{ts.hour:02d}/data.json"
    container = blob_client.get_container_client(SILVER_CONTAINER)
    container.upload_blob(
        name=path,
        data=json.dumps(rows, ensure_ascii=False, default=str, indent=2),
        overwrite=True
    )
    log.info(f"  ✓ Silver : {path} ({len(rows)} lignes)")

def transform_aqicn(blob_client, pg_conn, ts):
    files = list_bronze_files(blob_client, "aqicn", ts)
    if not files:
        log.warning("[AQICN] Aucun fichier Bronze trouvé")
        return 0
    rows = []
    seen = set()
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue
        meta = payload.get("meta", {})
        d    = payload.get("data", {})
        iaqi = d.get("iaqi", {})
        def v(k): return iaqi.get(k, {}).get("v")
        slug  = meta.get("ville_slug", "")
        ville = meta.get("ville_nom", "")
        mesure_le = None
        ts_raw = d.get("time", {}).get("s")
        if ts_raw:
            try:
                mesure_le = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S")
            except ValueError:
                pass
        key = (slug, str(mesure_le))
        if key in seen:
            continue
        seen.add(key)
        row = {
            "ville_id":          VILLES.get(slug),
            "collecte_le":       ts.replace(tzinfo=None),
            "mesure_le":         mesure_le,
            "station_timezone":  d.get("time", {}).get("tz"),
            "aqi_global":        clean("aqi",         d.get("aqi"), ville),
            "pm25":              clean("pm25",        v("pm25"),    ville),
            "pm10":              clean("pm10",        v("pm10"),    ville),
            "no2":               clean("no2",         v("no2"),     ville),
            "o3":                clean("o3",          v("o3"),      ville),
            "co":                clean("co",          v("co"),      ville),
            "so2":               clean("so2",         v("so2"),     ville),
            "temperature":       clean("temperature", v("t"),       ville),
            "humidite":          clean("humidite",    v("h"),       ville),
            "pression":          clean("pression",    v("p"),       ville),
            "vent":              clean("vent",        v("w"),       ville),
            "polluant_dominant": d.get("dominentpol"),
            "station_nom":       d.get("city", {}).get("name"),
            "station_url":       d.get("city", {}).get("url"),
            "station_idx":       d.get("idx"),
            "attributions":      json.dumps(d.get("attributions", []), ensure_ascii=False),
        }
        rows.append(row)

    if rows:
        save_silver_json(blob_client, "aqicn", ts, rows)
        cur = pg_conn.cursor()
        for r in rows:
            if not r["ville_id"]:
                continue
            cur.execute("""
                INSERT INTO mesure_air_aqicn
                    (ville_id, collecte_le, mesure_le, station_timezone,
                     aqi_global, pm25, pm10, no2, o3, co, so2,
                     temperature, humidite, pression, vent,
                     polluant_dominant, station_nom, station_url,
                     station_idx, attributions)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING
            """, (
                r["ville_id"], r["collecte_le"], r["mesure_le"], r["station_timezone"],
                r["aqi_global"], r["pm25"], r["pm10"], r["no2"], r["o3"], r["co"], r["so2"],
                r["temperature"], r["humidite"], r["pression"], r["vent"],
                r["polluant_dominant"], r["station_nom"], r["station_url"],
                r["station_idx"], r["attributions"]
            ))
        pg_conn.commit()
        cur.close()
        log.info(f"[AQICN] {len(rows)} lignes → Silver + PostgreSQL")
    return len(rows)

def transform_owm_weather(blob_client, pg_conn, ts):
    files = list_bronze_files(blob_client, "owm_weather", ts)
    if not files:
        log.warning("[OWM_WEATHER] Aucun fichier Bronze trouvé")
        return 0
    rows = []
    seen = set()
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue
        meta  = payload.get("meta", {})
        d     = payload.get("data", {})
        slug  = meta.get("ville_slug", "")
        ville = meta.get("ville_nom", "")
        m     = d.get("main", {})
        w     = d.get("wind", {})
        cl    = d.get("clouds", {})
        wx    = d.get("weather", [{}])[0]
        mesure_le = None
        if d.get("dt"):
            mesure_le = datetime.fromtimestamp(d["dt"], tz=timezone.utc).replace(tzinfo=None)
        key = (slug, str(mesure_le))
        if key in seen:
            continue
        seen.add(key)
        row = {
            "ville_id":              VILLES.get(slug),
            "collecte_le":           ts.replace(tzinfo=None),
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
        save_silver_json(blob_client, "owm_weather", ts, rows)
        cur = pg_conn.cursor()
        for r in rows:
            if not r["ville_id"]:
                continue
            cur.execute("""
                INSERT INTO mesure_meteo
                    (ville_id, collecte_le, mesure_le,
                     temperature, temperature_ressentie, temp_min, temp_max,
                     pression_hpa, humidite_pct, vitesse_vent, direction_vent,
                     couverture_nuages, visibilite_m,
                     condition_code, condition_libelle, condition_desc)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING
            """, (
                r["ville_id"], r["collecte_le"], r["mesure_le"],
                r["temperature"], r["temperature_ressentie"], r["temp_min"], r["temp_max"],
                r["pression_hpa"], r["humidite_pct"], r["vitesse_vent"], r["direction_vent"],
                r["couverture_nuages"], r["visibilite_m"],
                r["condition_code"], r["condition_libelle"], r["condition_desc"]
            ))
        pg_conn.commit()
        cur.close()
        log.info(f"[OWM_WEATHER] {len(rows)} lignes → Silver + PostgreSQL")
    return len(rows)

def transform_owm_pollution(blob_client, pg_conn, ts):
    files = list_bronze_files(blob_client, "owm_pollution", ts)
    if not files:
        log.warning("[OWM_POLLUTION] Aucun fichier Bronze trouvé")
        return 0
    rows = []
    seen = set()
    for f in files:
        payload = read_bronze_json(blob_client, f)
        if not payload:
            continue
        meta  = payload.get("meta", {})
        d     = payload.get("data", {})
        slug  = meta.get("ville_slug", "")
        ville = meta.get("ville_nom", "")
        comp  = d.get("components", {})
        mesure_le = None
        if d.get("dt"):
            mesure_le = datetime.fromtimestamp(d["dt"], tz=timezone.utc).replace(tzinfo=None)
        key = (slug, str(mesure_le))
        if key in seen:
            continue
        seen.add(key)
        row = {
            "ville_id":   VILLES.get(slug),
            "collecte_le": ts.replace(tzinfo=None),
            "mesure_le":  mesure_le,
            "aqi_owm":    clean("aqi_owm", d.get("main", {}).get("aqi"), ville),
            "co":         clean("co",      comp.get("co"),                ville),
            "no":         comp.get("no"),
            "no2":        clean("no2",     comp.get("no2"),               ville),
            "o3":         clean("o3",      comp.get("o3"),                ville),
            "so2":        clean("so2",     comp.get("so2"),               ville),
            "pm2_5":      clean("pm2_5",   comp.get("pm2_5"),             ville),
            "pm10":       clean("pm10",    comp.get("pm10"),              ville),
            "nh3":        clean("nh3",     comp.get("nh3"),               ville),
        }
        rows.append(row)

    if rows:
        save_silver_json(blob_client, "owm_pollution", ts, rows)
        cur = pg_conn.cursor()
        for r in rows:
            if not r["ville_id"]:
                continue
            cur.execute("""
                INSERT INTO mesure_pollution_owm
                    (ville_id, collecte_le, mesure_le,
                     aqi_owm, co, no, no2, o3, so2, pm2_5, pm10, nh3)
                VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
                ON CONFLICT DO NOTHING
            """, (
                r["ville_id"], r["collecte_le"], r["mesure_le"],
                r["aqi_owm"], r["co"], r["no"], r["no2"], r["o3"],
                r["so2"], r["pm2_5"], r["pm10"], r["nh3"]
            ))
        pg_conn.commit()
        cur.close()
        log.info(f"[OWM_POLLUTION] {len(rows)} lignes → Silver + PostgreSQL")
    return len(rows)


@app.timer_trigger(
    schedule="0 15 * * * *",
    arg_name="myTimer",
    run_on_startup=False,
    use_monitor=False
)
def goodair_transformation(myTimer: func.TimerRequest) -> None:
    ts = datetime.now(timezone.utc)
    log.info("=" * 60)
    log.info(f"GoodAir TRANSFORMATION Bronze→Silver+PostgreSQL — {ts.isoformat()}")

    blob_client = get_blob_client()
    pg_conn = None

    try:
        pg_conn = get_pg_conn()
        transform_aqicn(blob_client, pg_conn, ts)
        transform_owm_weather(blob_client, pg_conn, ts)
        transform_owm_pollution(blob_client, pg_conn, ts)
        log.info("TRANSFORMATION terminée — Silver + PostgreSQL OK")
    except Exception as e:
        log.critical(f"ALERTE PIPELINE : {e}")
    finally:
        if pg_conn:
            pg_conn.close()

    log.info("=" * 60)