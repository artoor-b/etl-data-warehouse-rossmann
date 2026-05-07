"""
extractors/rossmann_extractor.py
--------------------------------
Ładuje pliki Rossmanna (train.csv, store.csv) do schematu staging.

Strategie:
- store.csv: TRUNCATE + INSERT (dane referencyjne, mała kardynalność)
- train.csv: tryb przyrostowy - WHERE sale_date > HWM (high water mark)
              przy initial load HWM=NULL → bierze wszystko.
"""
from __future__ import annotations

import logging
from datetime import date
from pathlib import Path

import pandas as pd

from db_utils import get_dwh_hook, get_high_water_mark, update_high_water_mark, RunMetrics

LOG = logging.getLogger(__name__)

ROSSMANN_DATA_DIR = Path("/data/raw/rossmann")


def extract_stores(metrics: RunMetrics, run_id: int) -> int:
    """Ładuje store.csv → staging.stg_rossmann_stores.

    Strategia: full refresh (TRUNCATE + INSERT). Dane mają tylko 1115 wierszy
    i są de facto słownikiem - przyrostowość nie ma sensu.
    """
    csv_path = ROSSMANN_DATA_DIR / "store.csv"
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Brak {csv_path}. Uruchom ./scripts/download_rossmann.sh"
        )

    LOG.info(f"[stores] Reading {csv_path}")
    df = pd.read_csv(csv_path)
    metrics.rows_extracted = len(df)
    LOG.info(f"[stores] Read {len(df)} rows")

    # Normalizacja kolumn z naturalnymi typami
    df = df.rename(columns={
        "Store":                       "store_id",
        "StoreType":                   "store_type",
        "Assortment":                  "assortment",
        "CompetitionDistance":         "competition_distance",
        "CompetitionOpenSinceMonth":   "competition_open_since_month",
        "CompetitionOpenSinceYear":    "competition_open_since_year",
        "Promo2":                      "promo2",
        "Promo2SinceWeek":             "promo2_since_week",
        "Promo2SinceYear":             "promo2_since_year",
        "PromoInterval":               "promo_interval",
    })
    df["_source_file"] = csv_path.name

    # Walidacje: store_id musi być, competition_distance może być NaN
    bad = df[df["store_id"].isna()]
    if len(bad):
        metrics.rows_rejected += len(bad)
        df = df.dropna(subset=["store_id"])
        LOG.warning(f"[stores] Rejected {len(bad)} rows with NULL store_id")

    df["store_id"] = df["store_id"].astype(int)
    df["promo2"]   = df["promo2"].astype(int)

    # Pełen refresh do staging
    hook = get_dwh_hook()
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE staging.stg_rossmann_stores")

            # NaN → None bez warningów
            df = df.astype(object).where(pd.notnull(df), None)
            cols = [
                "store_id","store_type","assortment","competition_distance",
                "competition_open_since_month","competition_open_since_year",
                "promo2","promo2_since_week","promo2_since_year",
                "promo_interval","_source_file",
            ]
            rows = [tuple(r) for r in df[cols].itertuples(index=False, name=None)]
            from psycopg2.extras import execute_values
            execute_values(
                cur,
                f"INSERT INTO staging.stg_rossmann_stores ({','.join(cols)}) VALUES %s",
                rows,
                page_size=500,
            )
        conn.commit()

    metrics.rows_loaded = len(df)
    metrics.add_note(f"stores loaded: {len(df)}")
    return len(df)


def extract_sales(
    metrics: RunMetrics,
    run_id: int,
    *,
    start_date: date | None = None,
    end_date: date | None = None,
    use_hwm: bool = True,
) -> int:
    """Ładuje train.csv → staging.stg_rossmann_sales.

    Tryb przyrostowy:
      - jeśli use_hwm=True i istnieje HWM → ładujemy WHERE sale_date > HWM
      - parametry start_date/end_date pozwalają nadpisać zakres (backfill)

    HWM jest aktualizowane na końcu - po udanym ładowaniu fact_sales
    (a nie staging), więc tutaj tylko czytamy wartość, nie aktualizujemy.
    """
    csv_path = ROSSMANN_DATA_DIR / "train.csv"
    if not csv_path.exists():
        raise FileNotFoundError(
            f"Brak {csv_path}. Uruchom ./scripts/download_rossmann.sh"
        )

    # Wyznaczamy zakres dat do ekstrakcji
    if use_hwm and start_date is None:
        hwm = get_high_water_mark(source_name="rossmann_csv", target_table="staging.stg_rossmann_sales")
        if hwm:
            start_date = hwm
            metrics.add_note(f"HWM detected: ładuję dane PO {hwm}")
        else:
            metrics.add_note("HWM brak - initial load (cały plik)")

    LOG.info(f"[sales] Reading {csv_path} (start={start_date}, end={end_date})")
    # Plik ma ~1M wierszy - czytamy w chunkach
    chunk_iter = pd.read_csv(
        csv_path,
        parse_dates=["Date"],
        low_memory=False,
        chunksize=200_000,
    )

    hook = get_dwh_hook()
    total_extracted = 0
    total_loaded    = 0
    total_rejected  = 0
    max_date_seen: date | None = None

    from psycopg2.extras import execute_values
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            # Przy initial load - czyścimy staging
            if use_hwm and start_date is None:
                cur.execute("TRUNCATE TABLE staging.stg_rossmann_sales")

            for chunk_idx, df in enumerate(chunk_iter):
                total_extracted += len(df)
                df = df.rename(columns={
                    "Store":         "store_id",
                    "DayOfWeek":     "day_of_week",
                    "Date":          "sale_date",
                    "Sales":         "sales",
                    "Customers":     "customers",
                    "Open":          "is_open",
                    "Promo":         "is_promo",
                    "StateHoliday":  "state_holiday",
                    "SchoolHoliday": "school_holiday",
                })
                df["sale_date"] = pd.to_datetime(df["sale_date"]).dt.date

                # Filtrowanie po HWM lub jawnym zakresie
                if start_date is not None:
                    before = len(df)
                    df = df[df["sale_date"] > start_date]
                    LOG.debug(f"[sales] chunk {chunk_idx}: filter > {start_date}: {before}→{len(df)}")
                if end_date is not None:
                    df = df[df["sale_date"] <= end_date]

                if df.empty:
                    continue

                # Walidacje DQ - rejected nie jadą do staging
                bad_mask = df["store_id"].isna() | df["sale_date"].isna()
                if bad_mask.any():
                    total_rejected += int(bad_mask.sum())
                    df = df[~bad_mask]

                # state_holiday: '0' lub 'a/b/c' lub czasem int 0 - normalizujemy
                df["state_holiday"] = df["state_holiday"].astype(str).replace({"0": None, "0.0": None})

                df["_source_file"] = csv_path.name
                df["_row_hash"]    = (
                    df["store_id"].astype(str) + "|" + df["sale_date"].astype(str)
                )

                df = df.astype(object).where(pd.notnull(df), None)
                cols = [
                    "store_id","day_of_week","sale_date","sales","customers",
                    "is_open","is_promo","state_holiday","school_holiday",
                    "_source_file","_row_hash",
                ]
                rows = [tuple(r) for r in df[cols].itertuples(index=False, name=None)]
                execute_values(
                    cur,
                    f"INSERT INTO staging.stg_rossmann_sales ({','.join(cols)}) VALUES %s",
                    rows,
                    page_size=2000,
                )
                total_loaded += len(df)
                chunk_max = df["sale_date"].max()
                if max_date_seen is None or chunk_max > max_date_seen:
                    max_date_seen = chunk_max

                LOG.info(f"[sales] chunk {chunk_idx}: loaded {len(df)} rows (running total {total_loaded})")
        conn.commit()

    metrics.rows_extracted = total_extracted
    metrics.rows_loaded    = total_loaded
    metrics.rows_rejected  = total_rejected

    if max_date_seen is not None:
        metrics.add_note(f"max sale_date in this batch: {max_date_seen}")

    return total_loaded
