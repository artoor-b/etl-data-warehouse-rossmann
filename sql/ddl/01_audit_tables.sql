-- =====================================================================
-- 01_audit_tables.sql
-- Tabele audytowe wspierające zaawansowaną obsługę delty,
-- logowanie ETL i walidacje data quality.
-- =====================================================================

-- ---------------------------------------------------------------------
-- audit.etl_run_log
-- Każde uruchomienie taska ETL = jeden wiersz. Pozwala odtworzyć historię,
-- diagnozować awarie, mierzyć throughput (rows/s).
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.etl_run_log (
    run_id              BIGSERIAL PRIMARY KEY,
    dag_id              VARCHAR(128) NOT NULL,
    task_id             VARCHAR(128) NOT NULL,
    airflow_run_id      VARCHAR(256),
    run_type            VARCHAR(32)  NOT NULL CHECK (run_type IN ('initial', 'daily', 'backfill', 'manual')),
    target_table        VARCHAR(128),
    extract_source      VARCHAR(64),  -- 'rossmann_csv', 'open_meteo', 'holidays_lib'
    start_ts            TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    end_ts              TIMESTAMPTZ,
    duration_sec        NUMERIC GENERATED ALWAYS AS (
        EXTRACT(EPOCH FROM (end_ts - start_ts))
    ) STORED,
    status              VARCHAR(16)  NOT NULL CHECK (status IN ('running', 'success', 'failed', 'skipped'))
                        DEFAULT 'running',
    rows_extracted      BIGINT       DEFAULT 0,
    rows_loaded         BIGINT       DEFAULT 0,
    rows_rejected       BIGINT       DEFAULT 0,
    rows_updated        BIGINT       DEFAULT 0,  -- dla SCD2/upsert
    date_range_start    DATE,
    date_range_end      DATE,
    notes               TEXT,
    error_message       TEXT,
    error_traceback     TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_run_log_dag      ON audit.etl_run_log (dag_id, start_ts DESC);
CREATE INDEX IF NOT EXISTS idx_etl_run_log_status   ON audit.etl_run_log (status) WHERE status IN ('running', 'failed');
CREATE INDEX IF NOT EXISTS idx_etl_run_log_target   ON audit.etl_run_log (target_table, start_ts DESC);

COMMENT ON TABLE  audit.etl_run_log IS 'Logi wszystkich uruchomień ETL z metrykami';
COMMENT ON COLUMN audit.etl_run_log.run_type IS 'initial=pierwszy load, daily=przyrostowy, backfill=uzupełnienie luki, manual=ręczny';

-- ---------------------------------------------------------------------
-- audit.high_water_mark
-- Stan delty per tabela źródłowa - klucz w obsłudze przyrostowej.
-- Używane przez extractory żeby zapytać "od kiedy ładujemy nowe dane".
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.high_water_mark (
    source_name         VARCHAR(64)  NOT NULL,
    target_table        VARCHAR(128) NOT NULL,
    last_loaded_date    DATE,
    last_loaded_ts      TIMESTAMPTZ,
    last_loaded_id      BIGINT,
    last_run_id         BIGINT REFERENCES audit.etl_run_log (run_id),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_name, target_table)
);

COMMENT ON TABLE audit.high_water_mark IS 'High Water Mark - granica ostatnio załadowanych danych dla delty przyrostowej';

-- ---------------------------------------------------------------------
-- audit.dq_violations
-- Naruszenia reguł data quality. ETL nie przerywa się na warning,
-- tylko zapisuje violation - dane są ładowane w trybie 'best effort',
-- a operator dostaje raport.
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.dq_violations (
    violation_id        BIGSERIAL PRIMARY KEY,
    run_id              BIGINT REFERENCES audit.etl_run_log (run_id) ON DELETE CASCADE,
    detected_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    table_name          VARCHAR(128) NOT NULL,
    column_name         VARCHAR(128),
    rule_name           VARCHAR(128) NOT NULL,
    rule_description    TEXT,
    severity            VARCHAR(16)  NOT NULL CHECK (severity IN ('info', 'warn', 'error', 'critical')),
    violation_count     BIGINT       NOT NULL,
    sample_keys         JSONB,        -- np. {"store_id": [42, 87, 311], ...}
    notes               TEXT
);

CREATE INDEX IF NOT EXISTS idx_dq_violations_run        ON audit.dq_violations (run_id);
CREATE INDEX IF NOT EXISTS idx_dq_violations_table_rule ON audit.dq_violations (table_name, rule_name, detected_at DESC);

COMMENT ON TABLE audit.dq_violations IS 'Naruszenia reguł data quality wykryte podczas ETL';

-- ---------------------------------------------------------------------
-- audit.row_counts
-- Snapshot liczności wszystkich tabel po każdym ETL.
-- Pozwala wykryć regresje: "wczoraj fact_sales miał 800k, dziś 200k".
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS audit.row_counts (
    snapshot_id         BIGSERIAL PRIMARY KEY,
    run_id              BIGINT REFERENCES audit.etl_run_log (run_id) ON DELETE CASCADE,
    snapshot_ts         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    schema_name         VARCHAR(64)  NOT NULL,
    table_name          VARCHAR(128) NOT NULL,
    row_count           BIGINT       NOT NULL,
    delta_vs_previous   BIGINT       -- może być NULL przy pierwszym snapshot
);

CREATE INDEX IF NOT EXISTS idx_row_counts_table ON audit.row_counts (schema_name, table_name, snapshot_ts DESC);

-- ---------------------------------------------------------------------
-- Funkcja pomocnicza: rozpocznij/zakończ run
-- Używana w DAG-ach jako wygodny interfejs.
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION audit.start_run(
    p_dag_id        VARCHAR,
    p_task_id       VARCHAR,
    p_airflow_run_id VARCHAR,
    p_run_type      VARCHAR,
    p_target_table  VARCHAR,
    p_extract_source VARCHAR DEFAULT NULL,
    p_date_start    DATE    DEFAULT NULL,
    p_date_end      DATE    DEFAULT NULL
) RETURNS BIGINT AS $$
DECLARE
    v_run_id BIGINT;
BEGIN
    INSERT INTO audit.etl_run_log (
        dag_id, task_id, airflow_run_id, run_type,
        target_table, extract_source,
        date_range_start, date_range_end, status
    )
    VALUES (
        p_dag_id, p_task_id, p_airflow_run_id, p_run_type,
        p_target_table, p_extract_source,
        p_date_start, p_date_end, 'running'
    )
    RETURNING run_id INTO v_run_id;

    RETURN v_run_id;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION audit.finish_run(
    p_run_id        BIGINT,
    p_status        VARCHAR,
    p_rows_extracted BIGINT DEFAULT 0,
    p_rows_loaded   BIGINT DEFAULT 0,
    p_rows_rejected BIGINT DEFAULT 0,
    p_rows_updated  BIGINT DEFAULT 0,
    p_notes         TEXT   DEFAULT NULL,
    p_error_message TEXT   DEFAULT NULL
) RETURNS VOID AS $$
BEGIN
    UPDATE audit.etl_run_log
       SET end_ts          = NOW(),
           status          = p_status,
           rows_extracted  = p_rows_extracted,
           rows_loaded     = p_rows_loaded,
           rows_rejected   = p_rows_rejected,
           rows_updated    = p_rows_updated,
           notes           = p_notes,
           error_message   = p_error_message
     WHERE run_id = p_run_id;
END;
$$ LANGUAGE plpgsql;
