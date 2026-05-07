"""
plugins/db_utils.py
-------------------
Wspólne narzędzia dostępu do bazy DWH i audytu uruchomień ETL.

Wszystkie taski ETL korzystają z tych helperów żeby:
- ujednolicić sposób tworzenia połączeń (connection ID 'postgres_dwh' z Airflow),
- konsekwentnie logować start/koniec runa do audit.etl_run_log,
- raportować naruszenia data quality.
"""
from __future__ import annotations

import logging
import os
import traceback
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Any, Iterator

from airflow.providers.postgres.hooks.postgres import PostgresHook

LOG = logging.getLogger(__name__)

DEFAULT_CONN_ID = os.environ.get("DWH_CONN_ID", "postgres_dwh")


def get_dwh_hook(conn_id: str = DEFAULT_CONN_ID) -> PostgresHook:
    """Zwraca PostgresHook do hurtowni - jedno źródło prawdy dla połączeń."""
    return PostgresHook(postgres_conn_id=conn_id)


@contextmanager
def dwh_cursor(conn_id: str = DEFAULT_CONN_ID, autocommit: bool = False) -> Iterator[Any]:
    """Context manager udostępniający kursor; commit/rollback automatyczny."""
    hook = get_dwh_hook(conn_id)
    conn = hook.get_conn()
    conn.autocommit = autocommit
    cur = conn.cursor()
    try:
        yield cur
        if not autocommit:
            conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        cur.close()
        conn.close()


# =====================================================================
# Audyt - wrapper na audit.start_run / audit.finish_run
# =====================================================================

@dataclass
class RunMetrics:
    rows_extracted: int = 0
    rows_loaded:    int = 0
    rows_rejected:  int = 0
    rows_updated:   int = 0
    notes:          list[str] = field(default_factory=list)

    def add_note(self, msg: str) -> None:
        self.notes.append(msg)
        LOG.info(msg)


@contextmanager
def audit_run(
    *,
    dag_id: str,
    task_id: str,
    airflow_run_id: str | None,
    run_type: str,
    target_table: str,
    extract_source: str | None = None,
    date_start: date | None = None,
    date_end: date | None = None,
    conn_id: str = DEFAULT_CONN_ID,
) -> Iterator[tuple[int, RunMetrics]]:
    """
    Context manager logujący start/koniec ETL do audit.etl_run_log.

    Użycie:
        with audit_run(dag_id="...", task_id="...", run_type="daily",
                       target_table="dwh.fact_sales") as (run_id, metrics):
            metrics.rows_extracted = 1000
            metrics.rows_loaded    = 980
            metrics.rows_rejected  = 20

    Wyjście kontekstu zapisuje status:
      - 'success' jeśli brak wyjątku,
      - 'failed' jeśli wystąpił wyjątek (przekazany dalej).
    """
    metrics = RunMetrics()
    hook = get_dwh_hook(conn_id)

    # 1. Start runa
    sql_start = """
        SELECT audit.start_run(%s, %s, %s, %s, %s, %s, %s, %s)
    """
    run_id = hook.get_first(
        sql_start,
        parameters=(
            dag_id, task_id, airflow_run_id, run_type,
            target_table, extract_source, date_start, date_end,
        ),
    )[0]
    LOG.info(f"[audit] Started run_id={run_id} for {dag_id}.{task_id} → {target_table}")

    try:
        yield run_id, metrics
        # 2. Sukces
        hook.run(
            "SELECT audit.finish_run(%s, %s, %s, %s, %s, %s, %s)",
            parameters=(
                run_id, "success",
                metrics.rows_extracted, metrics.rows_loaded,
                metrics.rows_rejected, metrics.rows_updated,
                "; ".join(metrics.notes) or None,
            ),
        )
        LOG.info(
            f"[audit] Finished run_id={run_id} OK: "
            f"extracted={metrics.rows_extracted} loaded={metrics.rows_loaded} "
            f"rejected={metrics.rows_rejected} updated={metrics.rows_updated}"
        )
    except Exception as exc:
        # 3. Awaria - zapisujemy traceback, wyjątek leci dalej
        err_msg = f"{type(exc).__name__}: {exc}"
        tb = traceback.format_exc()
        try:
            hook.run(
                """
                UPDATE audit.etl_run_log
                   SET end_ts          = NOW(),
                       status          = 'failed',
                       rows_extracted  = %s,
                       rows_loaded     = %s,
                       rows_rejected   = %s,
                       error_message   = %s,
                       error_traceback = %s
                 WHERE run_id = %s
                """,
                parameters=(
                    metrics.rows_extracted, metrics.rows_loaded,
                    metrics.rows_rejected, err_msg, tb, run_id,
                ),
            )
        except Exception:
            LOG.exception("Failed to write failure status to audit log")
        LOG.error(f"[audit] Run {run_id} FAILED: {err_msg}")
        raise


def record_dq_violation(
    *,
    run_id: int,
    table_name: str,
    rule_name: str,
    rule_description: str,
    severity: str,
    violation_count: int,
    sample_keys: dict | None = None,
    column_name: str | None = None,
    notes: str | None = None,
    conn_id: str = DEFAULT_CONN_ID,
) -> None:
    """Zapisuje pojedyncze naruszenie reguły DQ do audit.dq_violations."""
    import json
    hook = get_dwh_hook(conn_id)
    hook.run(
        """
        INSERT INTO audit.dq_violations
            (run_id, table_name, column_name, rule_name, rule_description,
             severity, violation_count, sample_keys, notes)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s::JSONB, %s)
        """,
        parameters=(
            run_id, table_name, column_name, rule_name, rule_description,
            severity, violation_count,
            json.dumps(sample_keys) if sample_keys else None,
            notes,
        ),
    )


def update_high_water_mark(
    *,
    source_name: str,
    target_table: str,
    last_loaded_date: date | None = None,
    last_loaded_ts: datetime | None = None,
    last_loaded_id: int | None = None,
    run_id: int | None = None,
    conn_id: str = DEFAULT_CONN_ID,
) -> None:
    """Upsert HWM po udanym loadzie - klucz w obsłudze przyrostowej."""
    hook = get_dwh_hook(conn_id)
    hook.run(
        """
        INSERT INTO audit.high_water_mark
            (source_name, target_table, last_loaded_date,
             last_loaded_ts, last_loaded_id, last_run_id, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, NOW())
        ON CONFLICT (source_name, target_table) DO UPDATE
           SET last_loaded_date = COALESCE(EXCLUDED.last_loaded_date, audit.high_water_mark.last_loaded_date),
               last_loaded_ts   = COALESCE(EXCLUDED.last_loaded_ts,   audit.high_water_mark.last_loaded_ts),
               last_loaded_id   = COALESCE(EXCLUDED.last_loaded_id,   audit.high_water_mark.last_loaded_id),
               last_run_id      = EXCLUDED.last_run_id,
               updated_at       = NOW()
        """,
        parameters=(source_name, target_table, last_loaded_date,
                    last_loaded_ts, last_loaded_id, run_id),
    )


def get_high_water_mark(
    *, source_name: str, target_table: str, conn_id: str = DEFAULT_CONN_ID
) -> date | None:
    """Pobiera HWM (last_loaded_date) lub None gdy nie istnieje wpis."""
    hook = get_dwh_hook(conn_id)
    row = hook.get_first(
        """
        SELECT last_loaded_date
          FROM audit.high_water_mark
         WHERE source_name = %s AND target_table = %s
        """,
        parameters=(source_name, target_table),
    )
    return row[0] if row else None


def snapshot_row_counts(run_id: int, conn_id: str = DEFAULT_CONN_ID) -> None:
    """Snapshot liczności wszystkich tabel dwh.* i staging.* po runie.

    Iterujemy po tabelach po stronie Pythona (jedno COUNT(*) per tabela).
    To prostsze i bardziej niezawodne niż dynamiczny SQL z query_to_xml + xpath
    (który wymaga obsługi namespaces XSD i jest podatny na puste wyniki).

    Wolumeny i tak są małe - 12 tabel x 1ms = ~12ms total.
    """
    targets = [
        ("dwh",     "dim_date"),
        ("dwh",     "dim_state"),
        ("dwh",     "dim_store"),
        ("dwh",     "dim_weather"),
        ("dwh",     "dim_promo"),
        ("dwh",     "fact_sales"),
        ("staging", "stg_rossmann_sales"),
        ("staging", "stg_rossmann_stores"),
        ("staging", "stg_weather_daily"),
        ("staging", "stg_de_holidays"),
        ("staging", "stg_store_city_mapping"),
        ("staging", "ref_german_cities"),
    ]
    hook = get_dwh_hook(conn_id)
    rows: list[tuple] = []

    with hook.get_conn() as conn:
        with conn.cursor() as cur:
            for schema, table in targets:
                # Bezpieczne formatowanie identifierów - lista tabel jest hardcoded,
                # więc nie ma ryzyka SQL injection. Quotujemy przez %I-style przez format().
                cur.execute(
                    f'SELECT COUNT(*) FROM "{schema}"."{table}"'
                )
                count = cur.fetchone()[0]
                # Pobierz poprzedni snapshot tej tabeli (do delty)
                cur.execute(
                    """
                    SELECT row_count FROM audit.row_counts
                     WHERE schema_name = %s AND table_name = %s
                     ORDER BY snapshot_ts DESC LIMIT 1
                    """,
                    (schema, table),
                )
                prev = cur.fetchone()
                delta = count - prev[0] if prev else None
                rows.append((run_id, schema, table, count, delta))

            # Batch insert wszystkich snapshotów
            from psycopg2.extras import execute_values
            execute_values(
                cur,
                """
                INSERT INTO audit.row_counts
                    (run_id, schema_name, table_name, row_count, delta_vs_previous)
                VALUES %s
                """,
                rows,
                page_size=50,
            )
        conn.commit()

    LOG.info(f"[audit] Snapshot {len(rows)} tables for run_id={run_id}")