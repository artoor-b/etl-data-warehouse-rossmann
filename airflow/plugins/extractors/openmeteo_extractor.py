"""
extractors/openmeteo_extractor.py
---------------------------------
Pobiera dane pogodowe historyczne z Open-Meteo Archive API.

API:  https://archive-api.open-meteo.com/v1/archive
- bez klucza API,
- limit ~10k wywołań/dzień (lokalnie nieosiągalny),
- wspiera batch godzinowy lub dzienny.

Strategia:
1. Dla każdego unikalnego miasta (z ref_german_cities) pobieramy dzienne
   agregaty w zadanym zakresie dat.
2. Cache pliki JSON w /data/raw/weather/{city}_{from}_{to}.json - kolejny
   run dla tego samego okresu nie wywołuje API (idempotencja).
3. Rate limiting - 1s odstępu między wywołaniami (uprzejmość wobec API).
"""
from __future__ import annotations

import json
import logging
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Iterable

import requests
from tenacity import retry, stop_after_attempt, wait_exponential, retry_if_exception_type

from db_utils import get_dwh_hook, RunMetrics

LOG = logging.getLogger(__name__)

WEATHER_CACHE_DIR = Path("/data/raw/weather")
WEATHER_CACHE_DIR.mkdir(parents=True, exist_ok=True)

OPENMETEO_URL = "https://archive-api.open-meteo.com/v1/archive"
RATE_LIMIT_S  = 1.0
TIMEOUT_S     = 30


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=2, min=2, max=30),
    retry=retry_if_exception_type((requests.RequestException, requests.Timeout)),
    reraise=True,
)
def _fetch_weather_for_location(
    *, latitude: float, longitude: float, start: date, end: date
) -> dict:
    """Single API call z retry exponential backoff."""
    params = {
        "latitude":  latitude,
        "longitude": longitude,
        "start_date": start.isoformat(),
        "end_date":   end.isoformat(),
        "daily": ",".join([
            "temperature_2m_max",
            "temperature_2m_min",
            "temperature_2m_mean",
            "precipitation_sum",
            "rain_sum",
            "snowfall_sum",
            "wind_speed_10m_max",
            "weather_code",
        ]),
        "hourly": "relative_humidity_2m",  # do średniej dziennej wilgotności
        "timezone": "Europe/Berlin",
    }
    resp = requests.get(OPENMETEO_URL, params=params, timeout=TIMEOUT_S)
    resp.raise_for_status()
    return resp.json()


def _cache_path(city: str, start: date, end: date) -> Path:
    safe = city.replace(" ", "_").replace("ö", "oe").replace("ü", "ue").replace("ä", "ae").replace("ß", "ss")
    return WEATHER_CACHE_DIR / f"{safe}_{start.isoformat()}_{end.isoformat()}.json"


def _list_cities() -> list[dict]:
    """Pobiera listę miast referencyjnych z DB."""
    hook = get_dwh_hook()
    rows = hook.get_records(
        """
        SELECT city, state_code, latitude::FLOAT, longitude::FLOAT
          FROM staging.ref_german_cities
         ORDER BY city
        """
    )
    return [
        {"city": r[0], "state_code": r[1], "latitude": r[2], "longitude": r[3]}
        for r in rows
    ]


def extract_weather(
    metrics: RunMetrics,
    run_id: int,
    *,
    start_date: date,
    end_date: date,
    cities: Iterable[dict] | None = None,
) -> int:
    """Pobiera pogodę dla wszystkich miast w zakresie [start_date, end_date].

    Wynik agregowany do staging.stg_weather_daily (per miasto-dzień).

    Idempotencja: jeśli istnieje cache JSON dla tego (miasto, zakres),
    nie wywołujemy API; jeśli wiersz już istnieje w stg → ON CONFLICT DO UPDATE.
    """
    cities = list(cities) if cities else _list_cities()
    if not cities:
        raise RuntimeError("Brak miast w staging.ref_german_cities (zaseeduj DB)")

    LOG.info(f"[weather] Fetching {start_date}..{end_date} for {len(cities)} cities")

    rows_to_load: list[tuple] = []
    api_calls = 0
    cache_hits = 0
    rejected   = 0

    for c in cities:
        cache = _cache_path(c["city"], start_date, end_date)
        if cache.exists():
            cache_hits += 1
            data = json.loads(cache.read_text())
            LOG.debug(f"[weather] cache hit for {c['city']}")
        else:
            try:
                data = _fetch_weather_for_location(
                    latitude=c["latitude"],
                    longitude=c["longitude"],
                    start=start_date,
                    end=end_date,
                )
                api_calls += 1
                cache.write_text(json.dumps(data))
                time.sleep(RATE_LIMIT_S)
            except requests.RequestException as exc:
                LOG.error(f"[weather] API failed for {c['city']}: {exc}")
                rejected += (end_date - start_date).days + 1
                metrics.add_note(f"weather API failed for {c['city']}: {exc}")
                continue

        # Parsowanie: data["daily"] zawiera tablice indexowane po dniu
        daily = data.get("daily") or {}
        dates = daily.get("time") or []
        if not dates:
            LOG.warning(f"[weather] {c['city']}: brak danych w odpowiedzi API")
            continue

        # Wilgotność: hourly → średnia dzienna
        humidity_by_day = _aggregate_hourly_humidity(data)

        for i, d_str in enumerate(dates):
            d = date.fromisoformat(d_str)
            avg_t = _safe_get(daily, "temperature_2m_mean", i)
            min_t = _safe_get(daily, "temperature_2m_min", i)
            max_t = _safe_get(daily, "temperature_2m_max", i)
            precip = _safe_get(daily, "precipitation_sum", i, default=0.0)
            rain   = _safe_get(daily, "rain_sum", i, default=0.0)
            snow   = _safe_get(daily, "snowfall_sum", i, default=0.0)
            wind   = _safe_get(daily, "wind_speed_10m_max", i)
            wcode  = _safe_get(daily, "weather_code", i)
            humid  = humidity_by_day.get(d_str)

            rows_to_load.append((
                c["city"], c["state_code"], d,
                avg_t, min_t, max_t,
                precip, rain, snow,
                wind, humid, int(wcode) if wcode is not None else None,
            ))

    metrics.rows_extracted = len(rows_to_load)
    metrics.rows_rejected += rejected
    metrics.add_note(f"API calls: {api_calls}, cache hits: {cache_hits}")

    if not rows_to_load:
        LOG.warning("[weather] no rows to load")
        return 0

    # Upsert do staging
    from psycopg2.extras import execute_values
    hook = get_dwh_hook()
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            execute_values(
                cur,
                """
                INSERT INTO staging.stg_weather_daily (
                    city, state_code, weather_date,
                    avg_temperature_c, min_temperature_c, max_temperature_c,
                    total_precipitation_mm, total_rain_mm, total_snowfall_cm,
                    max_wind_kmh, avg_humidity_pct, dominant_weather_code
                ) VALUES %s
                ON CONFLICT (city, state_code, weather_date) DO UPDATE SET
                    avg_temperature_c       = EXCLUDED.avg_temperature_c,
                    min_temperature_c       = EXCLUDED.min_temperature_c,
                    max_temperature_c       = EXCLUDED.max_temperature_c,
                    total_precipitation_mm  = EXCLUDED.total_precipitation_mm,
                    total_rain_mm           = EXCLUDED.total_rain_mm,
                    total_snowfall_cm       = EXCLUDED.total_snowfall_cm,
                    max_wind_kmh            = EXCLUDED.max_wind_kmh,
                    avg_humidity_pct        = EXCLUDED.avg_humidity_pct,
                    dominant_weather_code   = EXCLUDED.dominant_weather_code,
                    _ingested_at            = NOW()
                """,
                rows_to_load,
                page_size=1000,
            )
        conn.commit()

    metrics.rows_loaded = len(rows_to_load)
    LOG.info(f"[weather] Loaded {len(rows_to_load)} city-day rows")
    return len(rows_to_load)


def _safe_get(obj: dict, key: str, idx: int, default=None):
    arr = obj.get(key)
    if arr is None or idx >= len(arr) or arr[idx] is None:
        return default
    return arr[idx]


def _aggregate_hourly_humidity(data: dict) -> dict[str, float]:
    """Średnia dzienna wilgotności z godzinowych odczytów."""
    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    values = hourly.get("relative_humidity_2m") or []
    if not times:
        return {}
    by_day: dict[str, list[float]] = {}
    for t, v in zip(times, values):
        if v is None:
            continue
        d = t[:10]   # "2014-07-01T13:00" → "2014-07-01"
        by_day.setdefault(d, []).append(v)
    return {d: round(sum(v) / len(v), 1) for d, v in by_day.items() if v}
