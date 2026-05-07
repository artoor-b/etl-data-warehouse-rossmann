-- =====================================================================
-- 04_seed_german_cities.sql
-- Referencyjna lista 25 niemieckich miast wraz ze współrzędnymi
-- geograficznymi i przyporządkowaniem do landu. Używana przez ETL
-- do deterministycznego przypisania store_id → miasto (i dalej do pobrania
-- pogody z Open-Meteo).
--
-- Tabela jest schematu staging żeby trzymać razem z innymi danymi
-- referencyjnymi pobieranymi do hurtowni.
-- =====================================================================

DROP TABLE IF EXISTS staging.ref_german_cities CASCADE;
CREATE TABLE staging.ref_german_cities (
    city_id         SERIAL PRIMARY KEY,
    city            VARCHAR(64) NOT NULL UNIQUE,
    state_code      VARCHAR(4)  NOT NULL,
    state_name      VARCHAR(64) NOT NULL,
    region          VARCHAR(16) NOT NULL,
    latitude        NUMERIC(8, 5) NOT NULL,
    longitude       NUMERIC(8, 5) NOT NULL,
    population      INTEGER       NOT NULL,
    weight          NUMERIC(6, 4) NOT NULL  -- udział w totalnej populacji - dla rozkładu sklepów
);

INSERT INTO staging.ref_german_cities
    (city, state_code, state_name, region, latitude, longitude, population, weight) VALUES
    -- Top 10 miast - obsługują największy procent sklepów
    ('Berlin',          'BE', 'Berlin',                'Ost',  52.52000, 13.40500, 3677000, 0.1500),
    ('Hamburg',         'HH', 'Hamburg',               'Nord', 53.55110, 9.99370,  1906000, 0.0800),
    ('München',         'BY', 'Bayern',                'Süd',  48.13720, 11.57560, 1488000, 0.0700),
    ('Köln',            'NW', 'Nordrhein-Westfalen',   'West', 50.93750, 6.96030,  1083000, 0.0600),
    ('Frankfurt',       'HE', 'Hessen',                'Mitte',50.11090, 8.68210,   764000, 0.0500),
    ('Stuttgart',       'BW', 'Baden-Württemberg',     'Süd',  48.77580, 9.18290,   626000, 0.0500),
    ('Düsseldorf',      'NW', 'Nordrhein-Westfalen',   'West', 51.22770, 6.77350,   620000, 0.0500),
    ('Dortmund',        'NW', 'Nordrhein-Westfalen',   'West', 51.51370, 7.46530,   587000, 0.0400),
    ('Essen',           'NW', 'Nordrhein-Westfalen',   'West', 51.45080, 7.01310,   580000, 0.0400),
    ('Leipzig',         'SN', 'Sachsen',               'Ost',  51.33970, 12.37310,  587000, 0.0400),
    -- Średnie miasta - po jednym z większości landów
    ('Bremen',          'HB', 'Bremen',                'Nord', 53.07930, 8.80170,   567000, 0.0300),
    ('Dresden',         'SN', 'Sachsen',               'Ost',  51.05040, 13.73730,  556000, 0.0300),
    ('Hannover',        'NI', 'Niedersachsen',         'Nord', 52.37590, 9.73200,   538000, 0.0300),
    ('Nürnberg',        'BY', 'Bayern',                'Süd',  49.45210, 11.07670,  515000, 0.0300),
    ('Mannheim',        'BW', 'Baden-Württemberg',     'Süd',  49.48750, 8.46600,   309000, 0.0250),
    ('Karlsruhe',       'BW', 'Baden-Württemberg',     'Süd',  49.00690, 8.40380,   313000, 0.0250),
    ('Wiesbaden',       'HE', 'Hessen',                'Mitte',50.07820, 8.23980,   278000, 0.0250),
    ('Saarbrücken',     'SL', 'Saarland',              'West', 49.23540, 6.99690,   180000, 0.0200),
    ('Mainz',           'RP', 'Rheinland-Pfalz',       'West', 49.99290, 8.24730,   217000, 0.0200),
    ('Erfurt',          'TH', 'Thüringen',             'Mitte',50.98480, 11.02990,  213000, 0.0200),
    ('Magdeburg',       'ST', 'Sachsen-Anhalt',        'Ost',  52.12050, 11.62760,  238000, 0.0200),
    ('Kiel',            'SH', 'Schleswig-Holstein',    'Nord', 54.32330, 10.13940,  246000, 0.0200),
    ('Rostock',         'MV', 'Mecklenburg-Vorpommern','Nord', 54.09240, 12.09910,  208000, 0.0150),
    ('Potsdam',         'BB', 'Brandenburg',           'Ost',  52.39060, 13.06450,  183000, 0.0150),
    ('Augsburg',        'BY', 'Bayern',                'Süd',  48.36680, 10.89800,  297000, 0.0250)
ON CONFLICT (city) DO NOTHING;

CREATE INDEX IF NOT EXISTS idx_ref_german_cities_state ON staging.ref_german_cities (state_code);

DO $$
DECLARE v INT; v_total NUMERIC;
BEGIN
    SELECT COUNT(*), SUM(weight) INTO v, v_total FROM staging.ref_german_cities;
    RAISE NOTICE 'ref_german_cities: % cities, total weight=%', v, ROUND(v_total, 4);
END $$;
