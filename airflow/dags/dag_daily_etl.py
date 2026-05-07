"""
dag_daily_etl.py
----------------
Codzienny ETL przyrostowy - ładuje tylko nowe daty (delta).

Mechanizm delty:
  - HWM (high_water_mark) wskazuje ostatnio załadowany dzień.
  - Z train.csv bierzemy WHERE sale_date > HWM.
  - Pogodę dla [HWM+1, HWM+window] pobieramy z Open-Meteo (cache).
  - dim_store: SCD2 detect & insert (jeśli zmiana w store.csv).

Schedule:
  - dla projektu: codziennie o 04:00 (cron '0 4 * * *')
  - można też uruchomić ręcznie z parametrem `--conf {"window_days": 7}`
    żeby przyspieszyć demo.
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta

from airflow.decorators import dag, task

from db_utils import audit_run, get_high_water_mark, snapshot_row_counts
from extractors.rossmann_extractor   import extract_stores, extract_sales
from extractors.openmeteo_extractor  import extract_weather
from extractors.holidays_extractor   import extract_holidays
from transformers.store_city_mapper  import map_stores_to_cities
from loaders.dim_loader              import load_dim_store_scd2, load_dim_weather_upsert
from loaders.fact_loader             import load_fact_sales

DAG_ID = "dwh_daily_etl"

# Domyślny krok przyrostowy: 7 dni (rozsądny dla demo, w produkcji 1)
DEFAULT_WINDOW_DAYS = 7
# Granica górna - zbiór Rossmanna kończy się tutaj
DATA_END_DATE = date.fromisoformat("2015-07-31")


@dag(
    dag_id=DAG_ID,
    description="Daily incremental ETL - delta load po HWM",
    schedule="0 4 * * *",  # codziennie o 4:00
    start_date=datetime(2026, 5, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dwh", "daily", "delta"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=5),
        "execution_timeout": timedelta(hours=1),
    },
)
def daily_etl_dag():
    @task
    def t_resolve_window(**context) -> dict:
        """Wyznacza okno [start, end] do ładowania na podstawie HWM."""
        conf = context["dag_run"].conf or {}
        window_days = int(conf.get("window_days", DEFAULT_WINDOW_DAYS))

        hwm = get_high_water_mark(
            source_name="rossmann_csv", target_table="dwh.fact_sales"
        )
        if hwm is None:
            raise RuntimeError(
                "Brak HWM - uruchom najpierw dwh_initial_load"
            )

        start = hwm + timedelta(days=1)
        end   = min(start + timedelta(days=window_days - 1), DATA_END_DATE)

        if start > DATA_END_DATE:
            raise ValueError(
                f"HWM ({hwm}) już osiągnął koniec zbioru danych ({DATA_END_DATE})"
            )

        result = {"start": start.isoformat(), "end": end.isoformat()}
        print(f"[window] HWM={hwm} → load {result}")
        return result

    @task
    def t_extract_stores(**context):
        # store.csv mógł się zmienić (nowy sklep, zmiana asortymentu) - zawsze refresh
        with audit_run(
            dag_id=DAG_ID, task_id="extract_stores",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="staging.stg_rossmann_stores",
            extract_source="rossmann_csv",
        ) as (run_id, m):
            extract_stores(m, run_id)
        return m.rows_loaded

    @task
    def t_extract_sales(window: dict, **context):
        start = date.fromisoformat(window["start"])
        end   = date.fromisoformat(window["end"])
        with audit_run(
            dag_id=DAG_ID, task_id="extract_sales",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="staging.stg_rossmann_sales",
            extract_source="rossmann_csv",
            date_start=start, date_end=end,
        ) as (run_id, m):
            # use_hwm=False bo świadomie podajemy zakres
            extract_sales(m, run_id, start_date=start - timedelta(days=1), end_date=end, use_hwm=False)
        return m.rows_loaded

    @task
    def t_map_stores_cities(stores_loaded: int, **context):
        with audit_run(
            dag_id=DAG_ID, task_id="map_stores_to_cities",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="staging.stg_store_city_mapping",
        ) as (run_id, m):
            map_stores_to_cities(m, run_id)
        return m.rows_loaded

    @task
    def t_extract_weather(window: dict, mapping_done: int, **context):
        start = date.fromisoformat(window["start"])
        end   = date.fromisoformat(window["end"])
        with audit_run(
            dag_id=DAG_ID, task_id="extract_weather",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="staging.stg_weather_daily",
            extract_source="open_meteo",
            date_start=start, date_end=end,
        ) as (run_id, m):
            extract_weather(m, run_id, start_date=start, end_date=end)
        return m.rows_loaded

    @task
    def t_load_dim_store(window: dict, stores_loaded: int, mapping_done: int, **context):
        start = date.fromisoformat(window["start"])
        with audit_run(
            dag_id=DAG_ID, task_id="load_dim_store",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="dwh.dim_store",
        ) as (run_id, m):
            load_dim_store_scd2(m, run_id, scd_effective_date=start.isoformat())
        return m.rows_loaded

    @task
    def t_load_dim_weather(weather_done: int, **context):
        with audit_run(
            dag_id=DAG_ID, task_id="load_dim_weather",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="dwh.dim_weather",
        ) as (run_id, m):
            load_dim_weather_upsert(m, run_id)
        return 0

    @task
    def t_load_fact_sales(
        window: dict, sales_done: int, dim_store_done: int,
        dim_weather_done: int, **context
    ):
        start = date.fromisoformat(window["start"])
        end   = date.fromisoformat(window["end"])
        with audit_run(
            dag_id=DAG_ID, task_id="load_fact_sales",
            airflow_run_id=context["run_id"], run_type="daily",
            target_table="dwh.fact_sales",
            date_start=start, date_end=end,
        ) as (run_id, m):
            load_fact_sales(m, run_id, start_date=start, end_date=end)
        return m.rows_loaded

    @task
    def t_refresh_mvs(fact_done: int, **context):
        from db_utils import dwh_cursor
        with dwh_cursor(autocommit=True) as cur:
            cur.execute("SELECT * FROM dwh.refresh_all_materialized_views()")
            results = cur.fetchall()
        for mv, dur in results:
            print(f"  refreshed {mv} in {float(dur):.2f}s")
        return len(results)

    @task
    def t_audit_snapshot(mvs_refreshed: int, **context):
        from db_utils import get_dwh_hook
        last = get_dwh_hook().get_first(
            "SELECT MAX(run_id) FROM audit.etl_run_log WHERE dag_id = %s",
            parameters=(DAG_ID,),
        )[0]
        snapshot_row_counts(last)
        return last

    # ====================================================================
    # Zależności (różne od initial_load - bo czytamy okno)
    # ====================================================================
    window      = t_resolve_window()
    stores      = t_extract_stores()
    sales       = t_extract_sales(window)
    mapping     = t_map_stores_cities(stores)
    weather     = t_extract_weather(window, mapping)
    dim_store   = t_load_dim_store(window, stores, mapping)
    dim_weather = t_load_dim_weather(weather)
    facts       = t_load_fact_sales(window, sales, dim_store, dim_weather)
    mvs         = t_refresh_mvs(facts)
    t_audit_snapshot(mvs)


daily_etl_dag()
