"""
GoodAir — Azure Function : EXTRACTION
=======================================
APIs (AQICN + OWM) → ADLS Gen2 Bronze

- Déclenché toutes les heures via Timer Trigger
- Écrit les JSON bruts dans Bronze partitionnés par source/année/mois/jour/heure
- Historisation complète — aucune donnée supprimée
- Toutes les données disponibles dans les APIs sont collectées
- Contrainte 3.1 : respect des quotas OWM (sleep entre appels)
- Contrainte 3.3 : capture horaire incrémentale
- Contrainte 3.4 : données en France Central
- Contrainte 3.5 : alertes en cas d'erreur pipeline
"""

import azure.functions as func
import logging
import os
import json
import time
import requests
from datetime import datetime, timezone
from azure.storage.blob import BlobServiceClient

app = func.FunctionApp()
log = logging.getLogger("goodair_extraction")

# ── Config ────────────────────────────────────────────────────────────────────
AQICN_TOKEN      = os.environ["AQICN_TOKEN"]
OWM_API_KEY      = os.environ["OWM_API_KEY"]
STORAGE_CONN     = os.environ["AZURE_STORAGE_CONNECTION_STRING"]
BRONZE_CONTAINER = "bronze"

# ── 30 villes françaises ──────────────────────────────────────────────────────
VILLES = [
    {"nom": "Paris",            "slug": "paris",            "lat": 48.8566, "lon":  2.3522},
    {"nom": "Lyon",             "slug": "lyon",             "lat": 45.7640, "lon":  4.8357},
    {"nom": "Marseille",        "slug": "marseille",        "lat": 43.2965, "lon":  5.3698},
    {"nom": "Toulouse",         "slug": "toulouse",         "lat": 43.6047, "lon":  1.4442},
    {"nom": "Bordeaux",         "slug": "bordeaux",         "lat": 44.8378, "lon": -0.5792},
    {"nom": "Lille",            "slug": "lille",            "lat": 50.6292, "lon":  3.0573},
    {"nom": "Strasbourg",       "slug": "strasbourg",       "lat": 48.5734, "lon":  7.7521},
    {"nom": "Nice",             "slug": "nice",             "lat": 43.7102, "lon":  7.2620},
    {"nom": "Nantes",           "slug": "nantes",           "lat": 47.2184, "lon": -1.5536},
    {"nom": "Grenoble",         "slug": "grenoble",         "lat": 45.1885, "lon":  5.7245},
    {"nom": "Rennes",           "slug": "rennes",           "lat": 48.1173, "lon": -1.6778},
    {"nom": "Reims",            "slug": "reims",            "lat": 49.2583, "lon":  4.0317},
    {"nom": "Le Havre",         "slug": "le-havre",         "lat": 49.4944, "lon":  0.1079},
    {"nom": "Saint-Etienne",    "slug": "saint-etienne",    "lat": 45.4347, "lon":  4.3900},
    {"nom": "Toulon",           "slug": "toulon",           "lat": 43.1242, "lon":  5.9280},
    {"nom": "Angers",           "slug": "angers",           "lat": 47.4784, "lon": -0.5632},
    {"nom": "Dijon",            "slug": "dijon",            "lat": 47.3220, "lon":  5.0415},
    {"nom": "Brest",            "slug": "brest",            "lat": 48.3905, "lon": -4.4860},
    {"nom": "Nimes",            "slug": "nimes",            "lat": 43.8367, "lon":  4.3601},
    {"nom": "Aix-en-Provence",  "slug": "aix-en-provence",  "lat": 43.5297, "lon":  5.4474},
    {"nom": "Clermont-Ferrand", "slug": "clermont-ferrand", "lat": 45.7772, "lon":  3.0870},
    {"nom": "Tours",            "slug": "tours",            "lat": 47.3941, "lon":  0.6848},
    {"nom": "Amiens",           "slug": "amiens",           "lat": 49.8942, "lon":  2.2957},
    {"nom": "Metz",             "slug": "metz",             "lat": 49.1193, "lon":  6.1757},
    {"nom": "Montpellier",      "slug": "montpellier",      "lat": 43.6108, "lon":  3.8767},
    {"nom": "Rouen",            "slug": "rouen",            "lat": 49.4432, "lon":  1.0999},
    {"nom": "Caen",             "slug": "caen",             "lat": 49.1829, "lon": -0.3707},
    {"nom": "Nancy",            "slug": "nancy",            "lat": 48.6921, "lon":  6.1844},
    {"nom": "Perpignan",        "slug": "perpignan",        "lat": 42.6887, "lon":  2.8948},
    {"nom": "Orleans",          "slug": "orleans",          "lat": 47.9029, "lon":  1.9039},
]


# ── Helpers ADLS Bronze ───────────────────────────────────────────────────────
def get_blob_client():
    return BlobServiceClient.from_connection_string(STORAGE_CONN)

def save_bronze(blob_client, source: str, slug: str, ts: datetime, payload: dict):
    """
    Sauvegarde JSON brut dans Bronze avec partitionnement temporel.
    Chemin : bronze/{source}/{année}/{mois}/{jour}/{heure}/{slug}.json
    Historisation complète — chaque heure crée un nouveau fichier.
    """
    path = (
        f"{source}/"
        f"{ts.year}/{ts.month:02d}/{ts.day:02d}/{ts.hour:02d}/"
        f"{slug}.json"
    )
    data = json.dumps(payload, ensure_ascii=False, indent=2)
    container = blob_client.get_container_client(BRONZE_CONTAINER)
    container.upload_blob(name=path, data=data, overwrite=True)
    log.info(f"  ✓ Bronze : {path}")


# ── AQICN : toutes les données disponibles ────────────────────────────────────
def fetch_aqicn(slug: str):
    """
    Récupère toutes les données AQICN :
    aqi, pm25, pm10, no2, o3, co, so2, t, h, p, w,
    timestamp, timezone, coordonnées station, url,
    attributions EPA, prévisions forecast (pm25, pm10, o3, uvi)
    """
    try:
        url = f"https://api.waqi.info/feed/{slug}/?token={AQICN_TOKEN}"
        r = requests.get(url, timeout=10)
        d = r.json()
        if d.get("status") == "ok":
            return d["data"]
        log.warning(f"[AQICN] {slug} : {d.get('message')}")
        return None
    except Exception as e:
        log.error(f"[AQICN] Erreur {slug}: {e}")
        return None


# ── OWM Météo : toutes les données disponibles ────────────────────────────────
def fetch_owm_weather(lat: float, lon: float):
    """
    Récupère toutes les données météo OWM :
    temp, feels_like, temp_min, temp_max, pressure, humidity,
    wind speed/direction, clouds, visibility, weather description
    """
    try:
        url = (
            f"https://api.openweathermap.org/data/2.5/weather"
            f"?lat={lat}&lon={lon}&appid={OWM_API_KEY}&units=metric&lang=fr"
        )
        r = requests.get(url, timeout=10)
        d = r.json()
        return d if d.get("cod") == 200 else None
    except Exception as e:
        log.error(f"[OWM_WEATHER] Erreur {lat},{lon}: {e}")
        return None


# ── OWM Pollution : toutes les données disponibles ────────────────────────────
def fetch_owm_pollution(lat: float, lon: float):
    """
    Récupère toutes les données pollution OWM :
    aqi (1-5), co, no, no2, o3, so2, pm2_5, pm10, nh3
    """
    try:
        url = (
            f"https://api.openweathermap.org/data/2.5/air_pollution"
            f"?lat={lat}&lon={lon}&appid={OWM_API_KEY}"
        )
        r = requests.get(url, timeout=10)
        items = r.json().get("list", [])
        return items[0] if items else None
    except Exception as e:
        log.error(f"[OWM_POLLUTION] Erreur {lat},{lon}: {e}")
        return None


# ── Timer Trigger — toutes les heures ─────────────────────────────────────────
@app.timer_trigger(
    schedule="0 0 * * * *",
    arg_name="myTimer",
    run_on_startup=True,
    use_monitor=False
)
def goodair_extraction(myTimer: func.TimerRequest) -> None:
    ts = datetime.now(timezone.utc)
    log.info("=" * 60)
    log.info(f"GoodAir EXTRACTION — {ts.isoformat()}")
    log.info("Écriture JSON bruts → ADLS Bronze")

    blob_client = get_blob_client()
    nb_ok = 0
    nb_erreurs = 0

    for ville in VILLES:
        nom  = ville["nom"]
        slug = ville["slug"]
        lat  = ville["lat"]
        lon  = ville["lon"]

        try:
            # ── 1. AQICN ─────────────────────────────────────────────────
            raw_aqicn = fetch_aqicn(slug)
            if raw_aqicn:
                save_bronze(blob_client, "aqicn", slug, ts, {
                    "meta": {
                        "source":       "AQICN",
                        "ville_nom":    nom,
                        "ville_slug":   slug,
                        "collecte_utc": ts.isoformat(),
                    },
                    "data": raw_aqicn
                })
            else:
                nb_erreurs += 1

            time.sleep(0.5)  # Respect quotas API (contrainte 3.1)

            # ── 2. OWM Météo ──────────────────────────────────────────────
            raw_weather = fetch_owm_weather(lat, lon)
            if raw_weather:
                save_bronze(blob_client, "owm_weather", slug, ts, {
                    "meta": {
                        "source":       "OWM_WEATHER",
                        "ville_nom":    nom,
                        "ville_slug":   slug,
                        "collecte_utc": ts.isoformat(),
                    },
                    "data": raw_weather
                })

            time.sleep(0.3)  # Respect quotas API (contrainte 3.1)

            # ── 3. OWM Pollution ──────────────────────────────────────────
            raw_pollution = fetch_owm_pollution(lat, lon)
            if raw_pollution:
                save_bronze(blob_client, "owm_pollution", slug, ts, {
                    "meta": {
                        "source":       "OWM_POLLUTION",
                        "ville_nom":    nom,
                        "ville_slug":   slug,
                        "collecte_utc": ts.isoformat(),
                    },
                    "data": raw_pollution
                })

            time.sleep(0.3)  # Respect quotas API (contrainte 3.1)

            nb_ok += 1
            log.info(f"  ✓ {nom} — AQICN + OWM collectés")

        except Exception as e:
            nb_erreurs += 1
            log.error(f"  ✗ {nom} — Erreur : {e}")

    log.info(f"EXTRACTION terminée : {nb_ok}/{len(VILLES)} OK, {nb_erreurs} erreurs")

    # Alerte pipeline si trop d'erreurs (contrainte 3.5)
    if nb_erreurs > len(VILLES) * 0.2:
        log.critical(f"ALERTE PIPELINE : {nb_erreurs} erreurs sur {len(VILLES)} villes !")

    log.info("=" * 60)