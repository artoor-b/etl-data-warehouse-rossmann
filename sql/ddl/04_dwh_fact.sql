-- =====================================================================
-- 04_dwh_fact.sql
-- Tabela faktów fact_sales.
-- Ziarnistość (grain): jeden wiersz = (sklep, data) - dzienne agregaty.
-- =====================================================================

DROP TABLE IF EXISTS dwh.fact_sales CASCADE;
CREATE TABLE dwh.fact_sales (
    -- Surrogate key (przydatny w obsłudze błędów / re-runów)
    sales_key               BIGSERIAL,
    -- Klucze obce do wymiarów
    date_key                INTEGER     NOT NULL REFERENCES dwh.dim_date    (date_key),
    store_key               BIGINT      NOT NULL REFERENCES dwh.dim_store   (store_key),
    weather_key             BIGINT      REFERENCES dwh.dim_weather (weather_key),
    promo_key               SMALLINT    NOT NULL REFERENCES dwh.dim_promo   (promo_key),
    state_key               SMALLINT    REFERENCES dwh.dim_state   (state_key),
    -- Degenerate dimensions (atrybuty silnie powiązane z faktem)
    state_holiday_type      VARCHAR(2),     -- 'a','b','c' lub NULL
    is_school_holiday       BOOLEAN     NOT NULL DEFAULT FALSE,
    is_open                 BOOLEAN     NOT NULL,
    -- ===== Miary =====
    sales_amount_eur        NUMERIC(12, 2) NOT NULL DEFAULT 0,
    customers_count         INTEGER     NOT NULL DEFAULT 0,
    avg_basket_value_eur    NUMERIC(8, 2) GENERATED ALWAYS AS (
        CASE WHEN customers_count > 0
             THEN ROUND(sales_amount_eur / customers_count, 2)
             ELSE 0 END
    ) STORED,
    -- ===== Miary pogodowe (denormalizacja - łatwiej do agregacji niż przez join) =====
    avg_temperature_c       NUMERIC(5, 2),
    min_temperature_c       NUMERIC(5, 2),
    max_temperature_c       NUMERIC(5, 2),
    total_precipitation_mm  NUMERIC(6, 2),
    max_wind_kmh            NUMERIC(5, 2),
    weather_code            INTEGER,
    -- ===== Audit =====
    etl_run_id              BIGINT      REFERENCES audit.etl_run_log (run_id),
    load_timestamp          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_system           VARCHAR(64) NOT NULL DEFAULT 'rossmann_csv+open_meteo',
    -- Klucz główny zawiera kolumny partycjonowania
    PRIMARY KEY (date_key, store_key)
);

-- Indeksy wspierające typowe wzorce zapytań
CREATE INDEX IF NOT EXISTS idx_fact_sales_date          ON dwh.fact_sales (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_store         ON dwh.fact_sales (store_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_weather       ON dwh.fact_sales (weather_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_promo         ON dwh.fact_sales (promo_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_state         ON dwh.fact_sales (state_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_run           ON dwh.fact_sales (etl_run_id);
-- Pokrywający indeks dla najczęstszych raportów (data + miary)
CREATE INDEX IF NOT EXISTS idx_fact_sales_date_open     ON dwh.fact_sales (date_key)
    INCLUDE (sales_amount_eur, customers_count) WHERE is_open = TRUE;

COMMENT ON TABLE  dwh.fact_sales IS 'Fakt sprzedaży - grain (sklep, data); 1 wiersz = 1 dzień handlowy w sklepie';
COMMENT ON COLUMN dwh.fact_sales.sales_amount_eur IS 'Dzienna wartość sprzedaży w EUR (z train.csv)';
COMMENT ON COLUMN dwh.fact_sales.avg_basket_value_eur IS 'Średnia wartość koszyka = sales/customers (computed)';

-- ---------------------------------------------------------------------
-- Materialized views - warstwa OLAP
-- Pre-agregaty często używane przez raporty BI; odświeżane po ETL.
-- ---------------------------------------------------------------------

-- 1) Sprzedaż dzienna na poziomie landu
DROP MATERIALIZED VIEW IF EXISTS dwh.mv_sales_state_day CASCADE;
CREATE MATERIALIZED VIEW dwh.mv_sales_state_day AS
SELECT
    f.date_key,
    d.date_actual,
    d.year,
    d.month,
    d.year_month,
    s.state_key,
    s.state_code,
    s.state_name,
    COUNT(DISTINCT f.store_key)                     AS open_stores_count,
    SUM(f.sales_amount_eur)                          AS total_sales_eur,
    SUM(f.customers_count)                           AS total_customers,
    AVG(f.sales_amount_eur) FILTER (WHERE f.is_open) AS avg_sales_per_open_store,
    AVG(f.avg_basket_value_eur) FILTER (WHERE f.customers_count > 0) AS avg_basket_value,
    AVG(f.avg_temperature_c)                         AS avg_temp_c,
    SUM(f.total_precipitation_mm)                    AS total_precip_mm
FROM dwh.fact_sales f
JOIN dwh.dim_date  d ON d.date_key  = f.date_key
JOIN dwh.dim_state s ON s.state_key = f.state_key
GROUP BY f.date_key, d.date_actual, d.year, d.month, d.year_month,
         s.state_key, s.state_code, s.state_name
WITH NO DATA;

CREATE UNIQUE INDEX IF NOT EXISTS uq_mv_sales_state_day
    ON dwh.mv_sales_state_day (date_key, state_key);

COMMENT ON MATERIALIZED VIEW dwh.mv_sales_state_day IS 'Pre-agregat dzienna sprzedaż x land - źródło raportów regionalnych';

-- 2) Wpływ pogody x miesiąc (kostka OLAP do drill-down)
DROP MATERIALIZED VIEW IF EXISTS dwh.mv_weather_impact_monthly CASCADE;
CREATE MATERIALIZED VIEW dwh.mv_weather_impact_monthly AS
SELECT
    d.year,
    d.month,
    d.year_month,
    w.weather_class,
    w.temp_range,
    w.precipitation_category,
    COUNT(*)                                         AS records,
    SUM(f.sales_amount_eur)                          AS total_sales_eur,
    AVG(f.sales_amount_eur) FILTER (WHERE f.is_open) AS avg_daily_sales,
    AVG(f.customers_count) FILTER (WHERE f.is_open)  AS avg_customers,
    AVG(f.avg_basket_value_eur) FILTER (WHERE f.customers_count > 0) AS avg_basket
FROM dwh.fact_sales f
JOIN dwh.dim_date    d ON d.date_key   = f.date_key
JOIN dwh.dim_weather w ON w.weather_key = f.weather_key
WHERE f.weather_key IS NOT NULL
GROUP BY d.year, d.month, d.year_month,
         w.weather_class, w.temp_range, w.precipitation_category
WITH NO DATA;

CREATE INDEX IF NOT EXISTS idx_mv_weather_impact_ym
    ON dwh.mv_weather_impact_monthly (year, month);

COMMENT ON MATERIALIZED VIEW dwh.mv_weather_impact_monthly IS 'Kostka OLAP: wpływ pogody x miesiąc - dla raportu 1';

-- ---------------------------------------------------------------------
-- Funkcja odświeżająca wszystkie MV - wywoływana na końcu ETL
-- ---------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dwh.refresh_all_materialized_views(
    p_run_id BIGINT DEFAULT NULL
) RETURNS TABLE (mv_name TEXT, refresh_duration_sec NUMERIC) AS $$
DECLARE
    rec     RECORD;
    t_start TIMESTAMPTZ;
BEGIN
    FOR rec IN
        SELECT schemaname, matviewname
          FROM pg_matviews
         WHERE schemaname = 'dwh'
         ORDER BY matviewname
    LOOP
        t_start := clock_timestamp();
        EXECUTE format('REFRESH MATERIALIZED VIEW CONCURRENTLY %I.%I', rec.schemaname, rec.matviewname);
        mv_name := rec.schemaname || '.' || rec.matviewname;
        refresh_duration_sec := EXTRACT(EPOCH FROM (clock_timestamp() - t_start));
        RETURN NEXT;
    END LOOP;
EXCEPTION
    -- Pierwsze odświeżenie nie może iść CONCURRENTLY (brak danych); fallback
    WHEN feature_not_supported OR object_not_in_prerequisite_state THEN
        FOR rec IN
            SELECT schemaname, matviewname FROM pg_matviews WHERE schemaname = 'dwh'
        LOOP
            EXECUTE format('REFRESH MATERIALIZED VIEW %I.%I', rec.schemaname, rec.matviewname);
        END LOOP;
END;
$$ LANGUAGE plpgsql;

COMMENT ON FUNCTION dwh.refresh_all_materialized_views IS 'Odświeża wszystkie MV w schemacie dwh (CONCURRENTLY z fallbackiem)';
