-- =====================================================================
-- 02_staging_tables.sql
-- Tabele staging - lustrzane odbicie surowych źródeł, bez transformacji
-- biznesowych. Tu dane lądują z extractorów; transformacje robimy
-- przy ładowaniu do dwh.*.
-- =====================================================================

-- ---------------------------------------------------------------------
-- staging.stg_rossmann_sales
-- Mirror pliku train.csv z konkursu Kaggle.
-- Klucz biznesowy: (store, date)
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_rossmann_sales CASCADE;
CREATE TABLE staging.stg_rossmann_sales (
    store_id            INTEGER,
    day_of_week         INTEGER,        -- 1=Mon..7=Sun (zgodnie z dataset)
    sale_date           DATE,
    sales               INTEGER,        -- EUR, dzienna wartość sprzedaży
    customers           INTEGER,        -- liczba klientów w danym dniu
    is_open             SMALLINT,       -- 0/1, niektóre sklepy zamknięte
    is_promo            SMALLINT,       -- 0/1, czy aktywna promocja
    state_holiday       VARCHAR(2),     -- 'a' public, 'b' Easter, 'c' Christmas, '0' brak
    school_holiday      SMALLINT,       -- 0/1, ferie szkolne
    -- audit columns
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file        TEXT,
    _row_hash           TEXT            -- md5 rozróżniający wiersze przy reload
);

CREATE INDEX IF NOT EXISTS idx_stg_sales_date     ON staging.stg_rossmann_sales (sale_date);
CREATE INDEX IF NOT EXISTS idx_stg_sales_store    ON staging.stg_rossmann_sales (store_id);
CREATE INDEX IF NOT EXISTS idx_stg_sales_ingested ON staging.stg_rossmann_sales (_ingested_at);

COMMENT ON TABLE staging.stg_rossmann_sales IS 'Surowe wiersze z train.csv Rossmanna';

-- ---------------------------------------------------------------------
-- staging.stg_rossmann_stores
-- Mirror store.csv - metadane sklepów
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_rossmann_stores CASCADE;
CREATE TABLE staging.stg_rossmann_stores (
    store_id                          INTEGER,
    store_type                        VARCHAR(2),    -- a, b, c, d
    assortment                        VARCHAR(2),    -- a basic, b extra, c extended
    competition_distance              NUMERIC,       -- metry
    competition_open_since_month      INTEGER,
    competition_open_since_year       INTEGER,
    promo2                            SMALLINT,      -- 0/1
    promo2_since_week                 INTEGER,
    promo2_since_year                 INTEGER,
    promo_interval                    VARCHAR(64),   -- np. 'Jan,Apr,Jul,Oct'
    -- audit
    _ingested_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_file                      TEXT
);

COMMENT ON TABLE staging.stg_rossmann_stores IS 'Surowe metadane sklepów z store.csv';

-- ---------------------------------------------------------------------
-- staging.stg_store_city_mapping
-- Mapowanie store_id → niemieckie miasto (deterministyczne).
-- Oryginalny dataset nie ma lokalizacji - generujemy ją skryptem
-- scripts/store_city_mapping.py żeby móc pobrać pogodę.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_store_city_mapping CASCADE;
CREATE TABLE staging.stg_store_city_mapping (
    store_id            INTEGER     PRIMARY KEY,
    city                VARCHAR(64) NOT NULL,
    state_code          VARCHAR(4)  NOT NULL,    -- BY, NW, BW, ...
    state_name          VARCHAR(64) NOT NULL,
    region              VARCHAR(16) NOT NULL,    -- Süd/Nord/Ost/West
    latitude            NUMERIC(8, 5) NOT NULL,
    longitude           NUMERIC(8, 5) NOT NULL,
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

COMMENT ON TABLE staging.stg_store_city_mapping IS 'Deterministyczne mapowanie store_id → miasto DE';

-- ---------------------------------------------------------------------
-- staging.stg_weather_daily
-- Dzienne agregaty pogody per (miasto, data) z Open-Meteo.
-- ETL agreguje godzinowe odpowiedzi API do dziennych metryk.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_weather_daily CASCADE;
CREATE TABLE staging.stg_weather_daily (
    city                    VARCHAR(64) NOT NULL,
    state_code              VARCHAR(4)  NOT NULL,
    weather_date            DATE        NOT NULL,
    avg_temperature_c       NUMERIC(5, 2),
    min_temperature_c       NUMERIC(5, 2),
    max_temperature_c       NUMERIC(5, 2),
    total_precipitation_mm  NUMERIC(6, 2),
    total_rain_mm           NUMERIC(6, 2),
    total_snowfall_cm       NUMERIC(6, 2),
    max_wind_kmh            NUMERIC(5, 2),
    avg_humidity_pct        NUMERIC(5, 2),
    dominant_weather_code   INTEGER,        -- WMO weather code
    _ingested_at            TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _api_call_id            UUID,            -- referencja do logu API
    PRIMARY KEY (city, state_code, weather_date)
);

CREATE INDEX IF NOT EXISTS idx_stg_weather_date ON staging.stg_weather_daily (weather_date);

COMMENT ON TABLE staging.stg_weather_daily IS 'Dzienne agregaty pogody per miasto z Open-Meteo';
COMMENT ON COLUMN staging.stg_weather_daily.dominant_weather_code IS 'WMO Weather interpretation code; 0=clear, 1-3=clouds, 51-67=rain, 71-77=snow, 95-99=thunderstorm';

-- ---------------------------------------------------------------------
-- staging.stg_de_holidays
-- Święta niemieckie z biblioteki holidays. Niektóre święta są tylko
-- w wybranych landach - state_code NULL = święto federalne.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS staging.stg_de_holidays CASCADE;
CREATE TABLE staging.stg_de_holidays (
    holiday_date        DATE        NOT NULL,
    holiday_name        VARCHAR(128) NOT NULL,
    state_code          VARCHAR(4),         -- NULL = federalne
    holiday_type        VARCHAR(32) NOT NULL DEFAULT 'public',
    _ingested_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Naturalny klucz - state_code może być NULL, więc COALESCE w wyrażonym indeksie
CREATE UNIQUE INDEX IF NOT EXISTS uq_stg_de_holidays_natural
    ON staging.stg_de_holidays (holiday_date, COALESCE(state_code, ''), holiday_name);

CREATE INDEX IF NOT EXISTS idx_stg_holidays_date ON staging.stg_de_holidays (holiday_date);

COMMENT ON TABLE staging.stg_de_holidays IS 'Święta niemieckie z biblioteki Python holidays';
