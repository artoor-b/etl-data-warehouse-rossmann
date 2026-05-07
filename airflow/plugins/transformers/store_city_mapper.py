"""
transformers/store_city_mapper.py
---------------------------------
Generuje deterministyczne mapowanie store_id → miasto niemieckie.

Algorytm: ważone przypisanie według populacji miast. store_id jest stałe,
więc to samo store zawsze trafia do tego samego miasta - dane pogody są
spójne między uruchomieniami ETL.
"""
from __future__ import annotations

import hashlib
import logging

from db_utils import get_dwh_hook, RunMetrics

LOG = logging.getLogger(__name__)


def map_stores_to_cities(metrics: RunMetrics, run_id: int) -> int:
    """Tworzy mapowanie store_id → city w staging.stg_store_city_mapping.

    Algorytm:
      1. Pobieramy listę miast z (city, state, lat, lon, weight)
      2. Budujemy CDF wag.
      3. Dla każdego store_id liczymy hash(store_id) % 10000 / 10000.0,
         i tym losowaniem wybieramy miasto z CDF.

    Hash zamiast modulo zapewnia równomierne rozproszenie sklepów po miastach
    proporcjonalnie do wag (populacji), a nie sekwencyjnie.
    """
    hook = get_dwh_hook()

    # 1. Lista miast z wagami
    cities = hook.get_records(
        """
        SELECT city, state_code, state_name, region,
               latitude::FLOAT, longitude::FLOAT, weight::FLOAT
          FROM staging.ref_german_cities
         ORDER BY city
        """
    )
    if not cities:
        raise RuntimeError("staging.ref_german_cities jest pusty - zaseeduj DB")

    # CDF
    total_w = sum(row[6] for row in cities)
    cdf = []
    acc = 0.0
    for row in cities:
        acc += row[6] / total_w
        cdf.append((row, acc))

    # 2. Wszystkie unikalne store_id ze stagingu
    store_ids = [row[0] for row in hook.get_records(
        "SELECT DISTINCT store_id FROM staging.stg_rossmann_stores ORDER BY store_id"
    )]

    metrics.rows_extracted = len(store_ids)
    if not store_ids:
        raise RuntimeError("staging.stg_rossmann_stores jest pusty - załaduj store.csv")

    # 3. Przypisanie + insert
    rows_to_load: list[tuple] = []
    for sid in store_ids:
        # deterministyczna wartość 0..1 z hash store_id
        h = hashlib.md5(str(sid).encode()).hexdigest()
        v = (int(h[:8], 16) % 10_000) / 10_000.0
        # wybieramy miasto z CDF
        chosen = next(c for c, p in cdf if v <= p)
        city, state_code, state_name, region, lat, lon, _ = chosen
        rows_to_load.append((sid, city, state_code, state_name, region, lat, lon))

    from psycopg2.extras import execute_values
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE staging.stg_store_city_mapping")
            execute_values(
                cur,
                """
                INSERT INTO staging.stg_store_city_mapping
                    (store_id, city, state_code, state_name, region, latitude, longitude)
                VALUES %s
                """,
                rows_to_load,
                page_size=500,
            )
        conn.commit()

    metrics.rows_loaded = len(rows_to_load)
    metrics.add_note(f"mapped {len(rows_to_load)} stores across {len(cities)} cities")

    # Sanity check - rozkład sklepów per miasto
    counts = hook.get_records(
        """
        SELECT city, COUNT(*) AS n
          FROM staging.stg_store_city_mapping
         GROUP BY city
         ORDER BY n DESC
         LIMIT 5
        """
    )
    LOG.info(f"[map] Top 5 cities by store count: {counts}")
    return len(rows_to_load)
