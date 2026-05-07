-- =====================================================================
-- 02_seed_dim_state.sql
-- 16 landów niemieckich + przybliżona populacja (mln) i przyporządkowanie
-- do regionu geograficznego. Statyczny słownik referencyjny.
-- =====================================================================

INSERT INTO dwh.dim_state (state_code, state_name, region, population_mln, is_city_state) VALUES
    ('BW', 'Baden-Württemberg',          'Süd',   11.10, FALSE),
    ('BY', 'Bayern',                     'Süd',   13.18, FALSE),
    ('BE', 'Berlin',                     'Ost',    3.66, TRUE),
    ('BB', 'Brandenburg',                'Ost',    2.51, FALSE),
    ('HB', 'Bremen',                     'Nord',   0.68, TRUE),
    ('HH', 'Hamburg',                    'Nord',   1.85, TRUE),
    ('HE', 'Hessen',                     'Mitte',  6.30, FALSE),
    ('MV', 'Mecklenburg-Vorpommern',     'Nord',   1.61, FALSE),
    ('NI', 'Niedersachsen',              'Nord',   8.00, FALSE),
    ('NW', 'Nordrhein-Westfalen',        'West',  17.93, FALSE),
    ('RP', 'Rheinland-Pfalz',            'West',   4.10, FALSE),
    ('SL', 'Saarland',                   'West',   0.98, FALSE),
    ('SN', 'Sachsen',                    'Ost',    4.05, FALSE),
    ('ST', 'Sachsen-Anhalt',             'Ost',    2.17, FALSE),
    ('SH', 'Schleswig-Holstein',         'Nord',   2.92, FALSE),
    ('TH', 'Thüringen',                  'Mitte',  2.11, FALSE)
ON CONFLICT (state_code) DO UPDATE
    SET state_name     = EXCLUDED.state_name,
        region         = EXCLUDED.region,
        population_mln = EXCLUDED.population_mln,
        is_city_state  = EXCLUDED.is_city_state;
