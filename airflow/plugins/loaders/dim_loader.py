"""
loaders/dim_loader.py
---------------------
Ładuje dane z staging.* do tabel wymiarów dwh.dim_*.

Strategie:
- dim_store:   SCD Type 2 (śledzimy zmiany asortyment/dystans/promo2)
- dim_weather: Type 1 upsert (insert nowych kategorii)
- dim_promo:   Type 1 - ładowane raz w seedzie, ETL tylko zwraca lookup
- dim_state:   Type 1 - ładowane raz w seedzie
"""
from __future__ import annotations

import logging

from db_utils import get_dwh_hook, RunMetrics

LOG = logging.getLogger(__name__)


# =====================================================================
# dim_store - SCD Type 2
# =====================================================================
def load_dim_store_scd2(metrics: RunMetrics, run_id: int, scd_effective_date: str) -> tuple[int, int]:
    """SCD Type 2 dla dim_store.

    Algorytm:
      1. Stagingowy wiersz vs aktualna wersja w dim_store (is_current=TRUE):
         - jeśli brak rekordu → INSERT nowej wersji (scd_version=1)
         - jeśli scd_change_hash różny → zamknij starą (is_current=FALSE,
           scd_end_date=effective_date-1) i wstaw nową (scd_version+1)
         - jeśli hash identyczny → nie rób nic
      2. Hash liczony z atrybutów śledzonych: assortment, competition_distance_bucket,
         promo2_active, promo_interval

    Argumenty:
      scd_effective_date: data, od której obowiązuje nowa wersja
        (zwykle dzień uruchomienia ETL).
    """
    hook = get_dwh_hook()
    sql = """
    WITH stg AS (
        SELECT
            s.store_id,
            s.store_type,
            s.assortment,
            CASE s.assortment WHEN 'a' THEN 'basic'
                              WHEN 'b' THEN 'extra'
                              WHEN 'c' THEN 'extended' END AS assortment_description,
            s.competition_distance::NUMERIC          AS competition_distance_m,
            CASE
                WHEN s.competition_distance IS NULL                  THEN 'unknown'
                WHEN s.competition_distance <  500                   THEN '<500m'
                WHEN s.competition_distance <  1000                  THEN '500m-1km'
                WHEN s.competition_distance <  3000                  THEN '1-3km'
                WHEN s.competition_distance <  10000                 THEN '3-10km'
                ELSE                                                       '>10km'
            END                                       AS competition_distance_bucket,
            CASE WHEN s.competition_open_since_year IS NOT NULL
                  AND s.competition_open_since_month IS NOT NULL
                 THEN MAKE_DATE(s.competition_open_since_year::INT,
                                s.competition_open_since_month::INT, 1)
                 ELSE NULL END                       AS competition_open_since,
            (s.competition_distance IS NOT NULL)     AS has_competition,
            (s.promo2 = 1)                           AS promo2_active,
            -- ISO-week to date: rok+tydzień → poniedziałek
            CASE WHEN s.promo2 = 1 AND s.promo2_since_year IS NOT NULL
                                   AND s.promo2_since_week IS NOT NULL
                 THEN TO_DATE(s.promo2_since_year::TEXT
                              || ' ' || LPAD(s.promo2_since_week::TEXT, 2, '0')
                              || ' 1', 'IYYY IW ID')
                 ELSE NULL END                       AS promo2_since,
            s.promo_interval,
            -- Lokalizacja z mapowania store→city
            m.city,
            m.state_code,
            m.latitude,
            m.longitude,
            -- Hash atrybutów SCD2
            MD5(
                COALESCE(s.assortment, '')                                 || '|' ||
                CASE
                    WHEN s.competition_distance IS NULL                  THEN 'unknown'
                    WHEN s.competition_distance <  500                   THEN '<500m'
                    WHEN s.competition_distance <  1000                  THEN '500m-1km'
                    WHEN s.competition_distance <  3000                  THEN '1-3km'
                    WHEN s.competition_distance <  10000                 THEN '3-10km'
                    ELSE                                                       '>10km'
                END                                                        || '|' ||
                COALESCE((s.promo2 = 1)::TEXT, 'NULL')                     || '|' ||
                COALESCE(s.promo_interval, '')
            ) AS scd_change_hash
          FROM staging.stg_rossmann_stores s
          LEFT JOIN staging.stg_store_city_mapping m USING (store_id)
    ),
    -- Wiersze, dla których nie ma jeszcze żadnej wersji w dim_store
    new_inserts AS (
        INSERT INTO dwh.dim_store (
            store_id, store_type, assortment, assortment_description,
            competition_distance_m, competition_distance_bucket,
            competition_open_since, has_competition,
            promo2_active, promo2_since, promo_interval,
            city, state_key, state_code, latitude, longitude,
            scd_start_date, scd_end_date, is_current, scd_version,
            scd_change_hash, scd_change_reason, etl_run_id
        )
        SELECT
            stg.store_id, stg.store_type, stg.assortment, stg.assortment_description,
            stg.competition_distance_m, stg.competition_distance_bucket,
            stg.competition_open_since, stg.has_competition,
            stg.promo2_active, stg.promo2_since, stg.promo_interval,
            stg.city, ds.state_key, stg.state_code, stg.latitude, stg.longitude,
            %(eff_date)s::DATE, NULL, TRUE, 1,
            stg.scd_change_hash, 'initial_version', %(run_id)s
          FROM stg
          LEFT JOIN dwh.dim_state ds ON ds.state_code = stg.state_code
         WHERE NOT EXISTS (
                SELECT 1 FROM dwh.dim_store d
                 WHERE d.store_id = stg.store_id
         )
        RETURNING store_id
    ),
    -- Wiersze, dla których aktualna wersja ma inny hash → zamknij starą
    expirations AS (
        UPDATE dwh.dim_store d
           SET is_current   = FALSE,
               scd_end_date = (%(eff_date)s::DATE - INTERVAL '1 day')::DATE,
               updated_at   = NOW()
          FROM stg
         WHERE d.store_id        = stg.store_id
           AND d.is_current      = TRUE
           AND d.scd_change_hash <> stg.scd_change_hash
        RETURNING d.store_id, d.scd_version
    ),
    -- Wstawiamy nową wersję dla każdego wygasłego rekordu
    new_versions AS (
        INSERT INTO dwh.dim_store (
            store_id, store_type, assortment, assortment_description,
            competition_distance_m, competition_distance_bucket,
            competition_open_since, has_competition,
            promo2_active, promo2_since, promo_interval,
            city, state_key, state_code, latitude, longitude,
            scd_start_date, scd_end_date, is_current, scd_version,
            scd_change_hash, scd_change_reason, etl_run_id
        )
        SELECT
            stg.store_id, stg.store_type, stg.assortment, stg.assortment_description,
            stg.competition_distance_m, stg.competition_distance_bucket,
            stg.competition_open_since, stg.has_competition,
            stg.promo2_active, stg.promo2_since, stg.promo_interval,
            stg.city, ds.state_key, stg.state_code, stg.latitude, stg.longitude,
            %(eff_date)s::DATE, NULL, TRUE,
            e.scd_version + 1,
            stg.scd_change_hash, 'attribute_change', %(run_id)s
          FROM stg
          JOIN expirations e ON e.store_id = stg.store_id
          LEFT JOIN dwh.dim_state ds ON ds.state_code = stg.state_code
        RETURNING store_id
    )
    SELECT
        (SELECT COUNT(*) FROM new_inserts)  AS inserts,
        (SELECT COUNT(*) FROM new_versions) AS versions
    """
    row = hook.get_first(sql, parameters={"eff_date": scd_effective_date, "run_id": run_id})
    inserts, versions = (row[0] or 0), (row[1] or 0)

    metrics.rows_loaded  = inserts
    metrics.rows_updated = versions
    metrics.add_note(f"dim_store: {inserts} new + {versions} new SCD2 versions")
    LOG.info(f"[dim_store] Inserts={inserts}, new SCD2 versions={versions}")
    return inserts, versions


# =====================================================================
# dim_weather - upsert kategorii faktycznie zaobserwowanych
# =====================================================================
def load_dim_weather_upsert(metrics: RunMetrics, run_id: int) -> int:
    """Dodaje do dim_weather kombinacje, których jeszcze nie ma."""
    hook = get_dwh_hook()
    sql = """
    WITH observed AS (
        SELECT DISTINCT
            CASE
                WHEN avg_temperature_c IS NULL THEN 'unknown'
                WHEN avg_temperature_c < 0     THEN 'freezing'
                WHEN avg_temperature_c < 5     THEN 'cold'
                WHEN avg_temperature_c < 12    THEN 'cool'
                WHEN avg_temperature_c < 20    THEN 'mild'
                WHEN avg_temperature_c < 27    THEN 'warm'
                ELSE                                'hot'
            END                                          AS temp_range,
            CASE
                WHEN total_precipitation_mm IS NULL THEN 'unknown'
                WHEN total_precipitation_mm = 0     THEN 'none'
                WHEN total_precipitation_mm < 2.5   THEN 'light'
                WHEN total_precipitation_mm < 10    THEN 'moderate'
                ELSE                                     'heavy'
            END                                          AS precipitation_category,
            CASE
                WHEN max_wind_kmh IS NULL THEN 'unknown'
                WHEN max_wind_kmh < 12    THEN 'calm'
                WHEN max_wind_kmh < 25    THEN 'breezy'
                WHEN max_wind_kmh < 50    THEN 'windy'
                ELSE                           'stormy'
            END                                          AS wind_category,
            CASE
                WHEN dominant_weather_code IS NULL                       THEN 'unknown'
                WHEN dominant_weather_code = 0                           THEN 'clear'
                WHEN dominant_weather_code BETWEEN 1  AND 3              THEN 'cloudy'
                WHEN dominant_weather_code BETWEEN 45 AND 48             THEN 'foggy'
                WHEN dominant_weather_code BETWEEN 51 AND 67             THEN 'rainy'
                WHEN dominant_weather_code BETWEEN 71 AND 77             THEN 'snowy'
                WHEN dominant_weather_code BETWEEN 80 AND 99             THEN 'mixed'
                ELSE                                                          'unknown'
            END                                          AS weather_class
          FROM staging.stg_weather_daily
    )
    INSERT INTO dwh.dim_weather (
        temp_range, precipitation_category, wind_category, weather_class,
        weather_description, is_adverse, is_pleasant
    )
    SELECT
        o.temp_range, o.precipitation_category, o.wind_category, o.weather_class,
        INITCAP(o.temp_range) || ', ' || o.weather_class
            || CASE WHEN o.precipitation_category NOT IN ('none','unknown')
                    THEN ' (' || o.precipitation_category || ' precip)' ELSE '' END,
        (o.temp_range IN ('freezing','cold')
         OR o.precipitation_category IN ('moderate','heavy')
         OR o.wind_category IN ('windy','stormy')
         OR o.weather_class IN ('snowy','rainy')),
        (o.temp_range IN ('mild','warm')
         AND o.precipitation_category = 'none'
         AND o.wind_category IN ('calm','breezy')
         AND o.weather_class IN ('clear','cloudy'))
      FROM observed o
    ON CONFLICT (temp_range, precipitation_category, wind_category, weather_class) DO NOTHING
    """
    rowcount = hook.run(sql, autocommit=True, return_last=False)
    metrics.add_note("dim_weather upsert done (only new combinations inserted)")
    return rowcount or 0
