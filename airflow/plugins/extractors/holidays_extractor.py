"""
extractors/holidays_extractor.py
--------------------------------
Generuje wiersze do staging.stg_de_holidays z biblioteki `holidays`.

Niemieckie święta są podzielone na:
- federalne (obowiązują we wszystkich landach) → state_code = NULL
- regionalne (wybrane landy) → state_code = 'BY','NW',...

Biblioteka `holidays` wspiera oba poziomy.
"""
from __future__ import annotations

import logging
from datetime import date

import holidays

from db_utils import get_dwh_hook, RunMetrics

LOG = logging.getLogger(__name__)

# Mapowanie nazw landów w bibliotece holidays na nasze state_code
# (lista landów wspieranych: https://python-holidays.readthedocs.io/)
DE_STATE_CODES = [
    "BW", "BY", "BE", "BB", "HB", "HH", "HE",
    "MV", "NI", "NW", "RP", "SL", "SN", "ST", "SH", "TH",
]


def extract_holidays(
    metrics: RunMetrics,
    run_id: int,
    *,
    start_year: int,
    end_year: int,
) -> int:
    """Generuje święta DE w zakresie lat [start_year, end_year] inclusive.

    Pełen refresh tabeli (TRUNCATE + INSERT). Wolumen mały (~50-200 wierszy/rok).
    """
    LOG.info(f"[holidays] Generating DE holidays for {start_year}-{end_year}")

    # 1. Federalne (state_code = NULL) - występują w każdym landzie
    federal = holidays.country_holidays("DE", years=range(start_year, end_year + 1))
    federal_set = {(d, name) for d, name in federal.items()}

    # 2. Regionalne - per land. Zbieramy wszystkie i odejmujemy federalne.
    rows: list[tuple] = []
    for d, name in federal_set:
        rows.append((d, name, None, "public"))

    for state in DE_STATE_CODES:
        try:
            sub = holidays.country_holidays("DE", subdiv=state, years=range(start_year, end_year + 1))
        except Exception as exc:
            LOG.warning(f"[holidays] subdiv={state} not supported: {exc}")
            continue
        for d, name in sub.items():
            if (d, name) not in federal_set:   # tylko unikalne dla landu
                rows.append((d, name, state, "public"))

    metrics.rows_extracted = len(rows)
    LOG.info(f"[holidays] Generated {len(rows)} (date, name, state) tuples")

    if not rows:
        return 0

    from psycopg2.extras import execute_values
    hook = get_dwh_hook()
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("TRUNCATE TABLE staging.stg_de_holidays")
            execute_values(
                cur,
                """
                INSERT INTO staging.stg_de_holidays
                    (holiday_date, holiday_name, state_code, holiday_type)
                VALUES %s
                """,
                rows,
                page_size=500,
            )
        conn.commit()

    metrics.rows_loaded = len(rows)
    metrics.add_note(f"holidays: {len(rows)} (federal + 16 states)")

    # Aktualizujemy też dim_date - flaga is_de_public_holiday i nazwa
    # (bierzemy tylko federalne; regionalne za bardzo rozdrabniają wymiar)
    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE dwh.dim_date d
                   SET is_de_public_holiday = TRUE,
                       holiday_name         = h.name_concat
                  FROM (
                       SELECT holiday_date,
                              STRING_AGG(holiday_name, '; ' ORDER BY holiday_name) AS name_concat
                         FROM staging.stg_de_holidays
                        WHERE state_code IS NULL
                        GROUP BY holiday_date
                  ) h
                 WHERE d.date_actual = h.holiday_date
            """)
            cur.execute("""
                UPDATE dwh.dim_date
                   SET is_de_public_holiday = FALSE,
                       holiday_name         = NULL
                 WHERE date_actual NOT IN (
                       SELECT DISTINCT holiday_date
                         FROM staging.stg_de_holidays
                        WHERE state_code IS NULL
                 )
            """)
            updated = cur.rowcount
        conn.commit()

    metrics.add_note(f"dim_date holiday flags refreshed")
    return len(rows)
