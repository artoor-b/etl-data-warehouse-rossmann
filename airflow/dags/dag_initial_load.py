"""
dag_initial_load.py
-------------------
Pierwsze pełne załadowanie hurtowni (bulk historical load).

Uruchamiany ręcznie:
  docker compose exec airflow-scheduler airflow dags trigger dwh_initial_load

Sekwencja:
  1. extract_stores         - store.csv → staging
  2. extract_sales_initial  - train.csv (cały plik) → staging
  3. extract_holidays       - holidays library → staging + update dim_date
  4. map_stores_to_cities   - deterministic store→city mapping
  5. extract_weather        - Open-Meteo dla wszystkich miast w zakresie
  6. load_dim_store         - SCD2 (pierwsza wersja każdego sklepu)
  7. load_dim_weather       - upsert kategorii pogody
  8. load_fact_sales        - join + insert do faktów
  9. refresh_materialized_views
 10. snapshot_row_counts    - audit liczności
"""
from __future__ import annotations

import os
from datetime import date, datetime, timedelta

from airflow.decorators import dag, task

from db_utils import (
    audit_run,
    snapshot_row_counts,
)
from extractors.rossmann_extractor   import extract_stores, extract_sales
from extractors.openmeteo_extractor  import extract_weather
from extractors.holidays_extractor   import extract_holidays
from transformers.store_city_mapper  import map_stores_to_cities
from loaders.dim_loader              import load_dim_store_scd2, load_dim_weather_upsert
from loaders.fact_loader             import load_fact_sales

DAG_ID = "dwh_initial_load"

# Zakres ładowania: domyślnie 2 lata, można nadpisać przez Airflow Variables / .env
INITIAL_START = date.fromisoformat(os.environ.get("INITIAL_LOAD_START_DATE", "2013-01-01"))
INITIAL_END   = date.fromisoformat(os.environ.get("INITIAL_LOAD_END_DATE",   "2014-12-31"))


@dag(
    dag_id=DAG_ID,
    description="Inicjalny bulk load hurtowni Rossmann + pogoda + święta",
    schedule=None,                 # tylko ręcznie
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dwh", "initial", "bulk"],
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
        "execution_timeout": timedelta(hours=2),
    },
)
def initial_load_dag():
    @task
    def t_extract_stores(**context):
        with audit_run(
            dag_id=DAG_ID, task_id="extract_stores",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="staging.stg_rossmann_stores",
            extract_source="rossmann_csv",
        ) as (run_id, m):
            extract_stores(m, run_id)
        return m.rows_loaded

    @task
    def t_extract_sales(**context):
        with audit_run(
            dag_id=DAG_ID, task_id="extract_sales",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="staging.stg_rossmann_sales",
            extract_source="rossmann_csv",
            date_start=INITIAL_START, date_end=INITIAL_END,
        ) as (run_id, m):
            extract_sales(m, run_id, start_date=None, end_date=INITIAL_END, use_hwm=False)
        return m.rows_loaded

    @task
    def t_extract_holidays(**context):
        with audit_run(
            dag_id=DAG_ID, task_id="extract_holidays",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="staging.stg_de_holidays",
            extract_source="holidays_lib",
        ) as (run_id, m):
            extract_holidays(m, run_id, start_year=2012, end_year=2018)
        return m.rows_loaded

    @task
    def t_map_stores_cities(stores_loaded: int, **context):
        # zależność od t_extract_stores wymuszona przez parametr
        with audit_run(
            dag_id=DAG_ID, task_id="map_stores_to_cities",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="staging.stg_store_city_mapping",
        ) as (run_id, m):
            map_stores_to_cities(m, run_id)
        return m.rows_loaded

    @task
    def t_extract_weather(mapping_done: int, **context):
        # zależność od mapowania store→city
        with audit_run(
            dag_id=DAG_ID, task_id="extract_weather",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="staging.stg_weather_daily",
            extract_source="open_meteo",
            date_start=INITIAL_START, date_end=INITIAL_END,
        ) as (run_id, m):
            extract_weather(m, run_id, start_date=INITIAL_START, end_date=INITIAL_END)
        return m.rows_loaded

    @task
    def t_load_dim_store(stores_loaded: int, mapping_done: int, **context):
        with audit_run(
            dag_id=DAG_ID, task_id="load_dim_store",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="dwh.dim_store",
        ) as (run_id, m):
            load_dim_store_scd2(m, run_id, scd_effective_date=INITIAL_START.isoformat())
        return m.rows_loaded

    @task
    def t_load_dim_weather(weather_loaded: int, **context):
        with audit_run(
            dag_id=DAG_ID, task_id="load_dim_weather",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="dwh.dim_weather",
        ) as (run_id, m):
            load_dim_weather_upsert(m, run_id)
        return 0

    @task
    def t_load_fact_sales(
        sales_loaded: int, dim_store_done: int, dim_weather_done: int,
        holidays_done: int, **context
    ):
        with audit_run(
            dag_id=DAG_ID, task_id="load_fact_sales",
            airflow_run_id=context["run_id"], run_type="initial",
            target_table="dwh.fact_sales",
            date_start=INITIAL_START, date_end=INITIAL_END,
        ) as (run_id, m):
            load_fact_sales(m, run_id, start_date=INITIAL_START, end_date=INITIAL_END)
        return m.rows_loaded

    @task
    def t_refresh_mvs(fact_loaded: int, **context):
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
        # Bierzemy run_id z ostatniego runu w audicie
        last = get_dwh_hook().get_first(
            "SELECT MAX(run_id) FROM audit.etl_run_log WHERE dag_id = %s",
            parameters=(DAG_ID,),
        )[0]
        snapshot_row_counts(last)
        return last

    # ====================================================================
    # Definicja zależności
    # ====================================================================
    stores      = t_extract_stores()
    sales       = t_extract_sales()
    holidays    = t_extract_holidays()
    mapping     = t_map_stores_cities(stores)
    weather     = t_extract_weather(mapping)
    dim_store   = t_load_dim_store(stores, mapping)
    dim_weather = t_load_dim_weather(weather)
    facts       = t_load_fact_sales(sales, dim_store, dim_weather, holidays)
    mvs         = t_refresh_mvs(facts)
    t_audit_snapshot(mvs)


initial_load_dag()
