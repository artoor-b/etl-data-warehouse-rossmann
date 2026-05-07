"""
loaders/fact_loader.py
----------------------
Ładuje fact_sales: join staging.stg_rossmann_sales z wymiarami,
kategoryzacja pogody, upsert do dwh.fact_sales.

Strategia delta:
- Jeśli wywołane z date_range, ładujemy tylko ten zakres
- Inaczej: bierzemy wszystko ze stagingu (HWM ustawiamy na końcu)
- ON CONFLICT (date_key, store_key) DO UPDATE - idempotencja
"""
from __future__ import annotations

import logging
from datetime import date

from db_utils import get_dwh_hook, RunMetrics, update_high_water_mark, record_dq_violation

LOG = logging.getLogger(__name__)


def load_fact_sales(
    metrics: RunMetrics,
    run_id: int,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
) -> int:
    """Ładuje fakty z staging do dwh.fact_sales.

    1. Joinujemy staging.stg_rossmann_sales z aktualnymi wersjami dim_store
       (is_current=TRUE), dim_date, dim_promo, dim_weather (po kategoryzacji),
       dim_state (z mapowania store→city).
    2. Pogodę bierzemy z staging.stg_weather_daily (city, date)
    3. Walidacje DQ w trakcie:
       - sales < 0           → violation 'negative_sales' (warn)
       - is_open=1 & sales=0 → violation 'open_no_sales'  (warn)
       - missing dim_store   → reject + violation 'unknown_store' (error)
    """
    hook = get_dwh_hook()

    # 1. Najpierw zapisujemy do tabeli tymczasowej żeby zliczyć DQ
    # Uwaga: staging trzymamy też w tej samej DB, więc używamy CTE in single SQL
    where_date = ""
    params: dict = {"run_id": run_id}
    if start_date:
        where_date += " AND s.sale_date >= %(start_date)s"
        params["start_date"] = start_date
    if end_date:
        where_date += " AND s.sale_date <= %(end_date)s"
        params["end_date"] = end_date

    # Walidacje DQ - wykonujemy przed insertem, żeby zalogować violations
    LOG.info("[fact] Running data quality checks...")
    dq_neg = hook.get_first(
        f"SELECT COUNT(*) FROM staging.stg_rossmann_sales s WHERE s.sales < 0 {where_date}",
        parameters=params,
    )[0]
    dq_open_zero = hook.get_first(
        f"""SELECT COUNT(*) FROM staging.stg_rossmann_sales s
            WHERE s.is_open = 1 AND s.sales = 0 {where_date}""",
        parameters=params,
    )[0]
    dq_unknown_store = hook.get_first(
        f"""SELECT COUNT(*) FROM staging.stg_rossmann_sales s
            WHERE NOT EXISTS (
                SELECT 1 FROM dwh.dim_store d
                WHERE d.store_id = s.store_id AND d.is_current = TRUE
            ) {where_date}""",
        parameters=params,
    )[0]

    if dq_neg > 0:
        record_dq_violation(
            run_id=run_id, table_name="staging.stg_rossmann_sales", column_name="sales",
            rule_name="non_negative", rule_description="Sales must be >= 0",
            severity="warn", violation_count=dq_neg,
        )
    if dq_open_zero > 0:
        record_dq_violation(
            run_id=run_id, table_name="staging.stg_rossmann_sales",
            rule_name="open_no_sales",
            rule_description="Open=1 ale sales=0 - prawdopodobnie ferie szkolne lub problem z danymi",
            severity="info", violation_count=dq_open_zero,
        )
    if dq_unknown_store > 0:
        record_dq_violation(
            run_id=run_id, table_name="staging.stg_rossmann_sales", column_name="store_id",
            rule_name="fk_dim_store",
            rule_description="store_id z sales bez odpowiednika w dim_store (is_current)",
            severity="error", violation_count=dq_unknown_store,
        )
        metrics.rows_rejected += dq_unknown_store

    # 2. Główny INSERT...SELECT z upsertem
    LOG.info(f"[fact] Loading from staging (date filter: {start_date}..{end_date})")
    sql = f"""
    INSERT INTO dwh.fact_sales (
        date_key, store_key, weather_key, promo_key, state_key,
        state_holiday_type, is_school_holiday, is_open,
        sales_amount_eur, customers_count,
        avg_temperature_c, min_temperature_c, max_temperature_c,
        total_precipitation_mm, max_wind_kmh, weather_code,
        etl_run_id, source_system
    )
    SELECT
        d.date_key,
        ds.store_key,
        dw.weather_key,
        dp.promo_key,
        ds.state_key,
        NULLIF(s.state_holiday, '0'),
        (s.school_holiday = 1),
        (s.is_open = 1),
        s.sales::NUMERIC,
        s.customers,
        w.avg_temperature_c,
        w.min_temperature_c,
        w.max_temperature_c,
        w.total_precipitation_mm,
        w.max_wind_kmh,
        w.dominant_weather_code,
        %(run_id)s,
        'rossmann_csv+open_meteo'
      FROM staging.stg_rossmann_sales s
      JOIN dwh.dim_date  d  ON d.date_actual = s.sale_date
      JOIN dwh.dim_store ds ON ds.store_id   = s.store_id AND ds.is_current = TRUE
      LEFT JOIN staging.stg_store_city_mapping m ON m.store_id = s.store_id
      LEFT JOIN staging.stg_weather_daily w
             ON w.city = m.city AND w.weather_date = s.sale_date
      LEFT JOIN dwh.dim_weather dw ON
             dw.temp_range = (CASE
                WHEN w.avg_temperature_c IS NULL THEN 'unknown'
                WHEN w.avg_temperature_c < 0     THEN 'freezing'
                WHEN w.avg_temperature_c < 5     THEN 'cold'
                WHEN w.avg_temperature_c < 12    THEN 'cool'
                WHEN w.avg_temperature_c < 20    THEN 'mild'
                WHEN w.avg_temperature_c < 27    THEN 'warm'
                ELSE                                  'hot' END)
        AND dw.precipitation_category = (CASE
                WHEN w.total_precipitation_mm IS NULL THEN 'unknown'
                WHEN w.total_precipitation_mm = 0     THEN 'none'
                WHEN w.total_precipitation_mm < 2.5   THEN 'light'
                WHEN w.total_precipitation_mm < 10    THEN 'moderate'
                ELSE                                       'heavy' END)
        AND dw.wind_category = (CASE
                WHEN w.max_wind_kmh IS NULL THEN 'unknown'
                WHEN w.max_wind_kmh < 12    THEN 'calm'
                WHEN w.max_wind_kmh < 25    THEN 'breezy'
                WHEN w.max_wind_kmh < 50    THEN 'windy'
                ELSE                             'stormy' END)
        AND dw.weather_class = (CASE
                WHEN w.dominant_weather_code IS NULL                 THEN 'unknown'
                WHEN w.dominant_weather_code = 0                     THEN 'clear'
                WHEN w.dominant_weather_code BETWEEN 1  AND 3        THEN 'cloudy'
                WHEN w.dominant_weather_code BETWEEN 45 AND 48       THEN 'foggy'
                WHEN w.dominant_weather_code BETWEEN 51 AND 67       THEN 'rainy'
                WHEN w.dominant_weather_code BETWEEN 71 AND 77       THEN 'snowy'
                WHEN w.dominant_weather_code BETWEEN 80 AND 99       THEN 'mixed'
                ELSE                                                      'unknown' END)
      JOIN dwh.dim_promo dp ON
             dp.promo_active                = (s.is_promo = 1)
         AND dp.promo2_active                = COALESCE(ds.promo2_active, FALSE)
         AND COALESCE(dp.promo_interval, '') = COALESCE(ds.promo_interval, '')
     WHERE s.store_id IS NOT NULL AND s.sale_date IS NOT NULL
       AND s.sales >= 0
       {where_date}
    ON CONFLICT (date_key, store_key) DO UPDATE SET
        weather_key            = EXCLUDED.weather_key,
        promo_key              = EXCLUDED.promo_key,
        state_key              = EXCLUDED.state_key,
        state_holiday_type     = EXCLUDED.state_holiday_type,
        is_school_holiday      = EXCLUDED.is_school_holiday,
        is_open                = EXCLUDED.is_open,
        sales_amount_eur       = EXCLUDED.sales_amount_eur,
        customers_count        = EXCLUDED.customers_count,
        avg_temperature_c      = EXCLUDED.avg_temperature_c,
        min_temperature_c      = EXCLUDED.min_temperature_c,
        max_temperature_c      = EXCLUDED.max_temperature_c,
        total_precipitation_mm = EXCLUDED.total_precipitation_mm,
        max_wind_kmh           = EXCLUDED.max_wind_kmh,
        weather_code           = EXCLUDED.weather_code,
        etl_run_id             = EXCLUDED.etl_run_id,
        load_timestamp         = NOW()
    """
    rowcount = hook.run(sql, parameters=params, autocommit=True, return_last=False)

    metrics.rows_loaded = rowcount or 0
    metrics.add_note(
        f"fact_sales: loaded/upserted {metrics.rows_loaded} rows "
        f"(DQ: neg={dq_neg}, open_no_sales={dq_open_zero}, unknown_store={dq_unknown_store})"
    )

    # 3. Aktualizujemy HWM dla source rossmann_csv
    max_loaded = hook.get_first(
        """
        SELECT MAX(d.date_actual)
          FROM dwh.fact_sales f JOIN dwh.dim_date d ON d.date_key = f.date_key
        """
    )[0]
    if max_loaded:
        update_high_water_mark(
            source_name="rossmann_csv",
            target_table="staging.stg_rossmann_sales",
            last_loaded_date=max_loaded,
            run_id=run_id,
        )
        update_high_water_mark(
            source_name="rossmann_csv",
            target_table="dwh.fact_sales",
            last_loaded_date=max_loaded,
            run_id=run_id,
        )
        metrics.add_note(f"HWM updated to {max_loaded}")

    return metrics.rows_loaded
