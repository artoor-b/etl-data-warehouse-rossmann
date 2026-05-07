-- =====================================================================
-- 03_dwh_dimensions.sql
-- Tabele wymiarów hurtowni:
--   dim_date    - kalendarz (Type 0, populowany seedem)
--   dim_store   - sklepy (Type 2, śledzenie zmian dystansu/asortymentu)
--   dim_weather - kategorie pogody (Type 1, upsert)
--   dim_promo   - kombinacje promocji (Type 1, mała kardynalność)
--   dim_state   - landy niemieckie (Type 1, statyczny słownik)
-- =====================================================================

-- ---------------------------------------------------------------------
-- dim_date - klasyczny wymiar dat
-- date_key w formacie YYYYMMDD jako INT - czytelny przy debugowaniu zapytań,
-- mniejsze indeksy niż BIGINT, joinable z literałami.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dwh.dim_date CASCADE;
CREATE TABLE dwh.dim_date (
    date_key            INTEGER     PRIMARY KEY,        -- YYYYMMDD
    date_actual         DATE        NOT NULL UNIQUE,
    -- Składowe daty
    year                SMALLINT    NOT NULL,
    quarter             SMALLINT    NOT NULL,
    month               SMALLINT    NOT NULL,
    day                 SMALLINT    NOT NULL,
    day_of_week         SMALLINT    NOT NULL,           -- 1=Mon..7=Sun (ISO)
    day_of_year         SMALLINT    NOT NULL,
    week_of_year        SMALLINT    NOT NULL,
    iso_week            SMALLINT    NOT NULL,
    iso_year            SMALLINT    NOT NULL,
    -- Etykiety tekstowe (przydatne w raportach BI)
    day_name            VARCHAR(16) NOT NULL,
    day_short_name      VARCHAR(4)  NOT NULL,
    month_name          VARCHAR(16) NOT NULL,
    month_short_name    VARCHAR(4)  NOT NULL,
    quarter_name        VARCHAR(8)  NOT NULL,           -- Q1..Q4
    year_quarter        VARCHAR(8)  NOT NULL,           -- 2014-Q3
    year_month          VARCHAR(8)  NOT NULL,           -- 2014-07
    -- Flagi i wzbogacenia
    is_weekend          BOOLEAN     NOT NULL,
    is_de_public_holiday BOOLEAN    NOT NULL DEFAULT FALSE,
    holiday_name        VARCHAR(128),
    season              VARCHAR(8)  NOT NULL,           -- Winter/Spring/Summer/Autumn
    -- Audit
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_date_actual    ON dwh.dim_date (date_actual);
CREATE INDEX IF NOT EXISTS idx_dim_date_year_q    ON dwh.dim_date (year, quarter);
CREATE INDEX IF NOT EXISTS idx_dim_date_year_m    ON dwh.dim_date (year, month);
CREATE INDEX IF NOT EXISTS idx_dim_date_holiday   ON dwh.dim_date (is_de_public_holiday) WHERE is_de_public_holiday = TRUE;

COMMENT ON TABLE dwh.dim_date IS 'Wymiar dat (Type 0) - 2012-01-01 do 2018-12-31';

-- ---------------------------------------------------------------------
-- dim_state - landy niemieckie (statyczny wymiar Type 1)
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dwh.dim_state CASCADE;
CREATE TABLE dwh.dim_state (
    state_key           SMALLSERIAL PRIMARY KEY,
    state_code          VARCHAR(4)  NOT NULL UNIQUE,
    state_name          VARCHAR(64) NOT NULL,
    region              VARCHAR(16) NOT NULL CHECK (region IN ('Süd', 'Nord', 'Ost', 'West', 'Mitte')),
    population_mln      NUMERIC(5, 2),                  -- demograficzny kontekst
    is_city_state       BOOLEAN     NOT NULL DEFAULT FALSE  -- Berlin, Hamburg, Bremen
);

COMMENT ON TABLE dwh.dim_state IS '16 landów niemieckich - słownik referencyjny (Type 1)';

-- ---------------------------------------------------------------------
-- dim_store - SCD Type 2
-- Śledzimy zmiany asortymentu, dystansu od konkurencji, statusu Promo2.
-- Klucz biznesowy: store_id; klucz hurtowniany: store_key (surrogate).
-- Tylko jedna wersja może być is_current=TRUE per store_id.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dwh.dim_store CASCADE;
CREATE TABLE dwh.dim_store (
    store_key                       BIGSERIAL   PRIMARY KEY,
    store_id                        INTEGER     NOT NULL,        -- natural key z Rossmanna
    -- Atrybuty stałe (Type 1 effectively - rzadko się zmieniają)
    store_type                      VARCHAR(2),                  -- a, b, c, d
    -- Atrybuty śledzone w SCD2
    assortment                      VARCHAR(2),                  -- a, b, c
    assortment_description          VARCHAR(16),                 -- basic/extra/extended
    competition_distance_m          NUMERIC,
    competition_distance_bucket     VARCHAR(16),                 -- '<500m','500-1km',...
    competition_open_since          DATE,                        -- derived from month+year
    has_competition                 BOOLEAN,
    promo2_active                   BOOLEAN     NOT NULL DEFAULT FALSE,
    promo2_since                    DATE,                        -- z week+year ISO
    promo_interval                  VARCHAR(64),
    -- Lokalizacja (Type 1, deterministycznie przypisana)
    city                            VARCHAR(64),
    state_key                       SMALLINT REFERENCES dwh.dim_state (state_key),
    state_code                      VARCHAR(4),
    latitude                        NUMERIC(8, 5),
    longitude                       NUMERIC(8, 5),
    -- Kolumny SCD Type 2
    scd_start_date                  DATE        NOT NULL,
    scd_end_date                    DATE,                        -- NULL = aktualna wersja
    is_current                      BOOLEAN     NOT NULL DEFAULT TRUE,
    scd_version                     INTEGER     NOT NULL DEFAULT 1,
    scd_change_hash                 TEXT        NOT NULL,        -- MD5 atrybutów SCD2
    scd_change_reason               VARCHAR(128),                -- np. 'competition_distance_changed'
    -- Audit
    created_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    etl_run_id                      BIGINT,
    -- Constraints
    UNIQUE (store_id, scd_start_date),
    CHECK ((is_current AND scd_end_date IS NULL) OR (NOT is_current AND scd_end_date IS NOT NULL))
);

-- Tylko jedna aktualna wersja per store_id
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_store_current
    ON dwh.dim_store (store_id)
    WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_dim_store_business      ON dwh.dim_store (store_id);
CREATE INDEX IF NOT EXISTS idx_dim_store_current_only  ON dwh.dim_store (store_id) WHERE is_current = TRUE;
CREATE INDEX IF NOT EXISTS idx_dim_store_state         ON dwh.dim_store (state_key);

COMMENT ON TABLE dwh.dim_store IS 'Sklepy Rossmann z historią zmian (SCD Type 2)';
COMMENT ON COLUMN dwh.dim_store.scd_change_hash IS 'MD5(assortment, competition_distance_bucket, promo2_active, promo_interval) - detekcja zmian';

-- ---------------------------------------------------------------------
-- dim_weather - wymiar kategoryczny pogody (Type 1)
-- Kombinacje (temp_range, precip_category, wind_category, weather_class)
-- są tworzone przy ładowaniu (upsert). Pre-populujemy w seedzie typowymi
-- kombinacjami żeby raporty miały komplet już przy pierwszym uruchomieniu.
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dwh.dim_weather CASCADE;
CREATE TABLE dwh.dim_weather (
    weather_key             BIGSERIAL   PRIMARY KEY,
    -- Cztery atrybuty kategoryczne tworzące naturalny klucz
    temp_range              VARCHAR(16) NOT NULL,    -- freezing, cold, cool, mild, warm, hot
    precipitation_category  VARCHAR(16) NOT NULL,    -- none, light, moderate, heavy
    wind_category           VARCHAR(16) NOT NULL,    -- calm, breezy, windy, stormy
    weather_class           VARCHAR(16) NOT NULL,    -- clear, cloudy, rainy, snowy, foggy, mixed
    -- Pochodne dla raportów
    weather_description     VARCHAR(64),             -- np. 'Cool & rainy, breezy'
    is_adverse              BOOLEAN     NOT NULL,    -- pogoda utrudniająca wyjście
    is_pleasant             BOOLEAN     NOT NULL,    -- ciepło/sucho/słonecznie
    -- Audit
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (temp_range, precipitation_category, wind_category, weather_class)
);

CREATE INDEX IF NOT EXISTS idx_dim_weather_class ON dwh.dim_weather (weather_class);
CREATE INDEX IF NOT EXISTS idx_dim_weather_temp  ON dwh.dim_weather (temp_range);

COMMENT ON TABLE dwh.dim_weather IS 'Kategorie pogody - kombinacje 4 atrybutów (Type 1)';

-- ---------------------------------------------------------------------
-- dim_promo - kombinacje promocji (Type 1, kardynalność ~12)
-- ---------------------------------------------------------------------
DROP TABLE IF EXISTS dwh.dim_promo CASCADE;
CREATE TABLE dwh.dim_promo (
    promo_key               SMALLSERIAL PRIMARY KEY,
    promo_active            BOOLEAN     NOT NULL,
    promo2_active           BOOLEAN     NOT NULL,
    promo_interval          VARCHAR(64),                -- 'Jan,Apr,Jul,Oct' lub NULL
    promo_intensity         VARCHAR(16) NOT NULL,        -- none/single/double
    promo_description       VARCHAR(96) NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- UNIQUE z wyrażeniem COALESCE musi być osobnym indeksem (SQL standard)
CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_promo_natural
    ON dwh.dim_promo (promo_active, promo2_active, COALESCE(promo_interval, ''));

COMMENT ON TABLE dwh.dim_promo IS 'Kombinacje promocji (Type 1) - źródło filtrowania w raportach';
