-- =====================================================================
-- 03_seed_dim_promo_weather.sql
-- Wstępne wypełnienie dim_promo (kombinacje promocji w Rossmannie)
-- oraz dim_weather (kategoryczne przedziały pogody).
-- Brakujące kombinacje pogody są dodawane dynamicznie przez ETL (upsert).
-- =====================================================================

-- ---------------------------------------------------------------------
-- dim_promo - 8 typowych kombinacji
-- promo (codzienna) x promo2 (kwartalna kontynuacja) x interwał
-- ---------------------------------------------------------------------
INSERT INTO dwh.dim_promo (promo_active, promo2_active, promo_interval, promo_intensity, promo_description) VALUES
    (FALSE, FALSE, NULL,                  'none',   'Brak promocji'),
    (TRUE,  FALSE, NULL,                  'single', 'Tylko Promo dzienna'),
    (FALSE, TRUE,  'Jan,Apr,Jul,Oct',     'single', 'Tylko Promo2 (Q-cycle: Jan/Apr/Jul/Oct)'),
    (FALSE, TRUE,  'Feb,May,Aug,Nov',     'single', 'Tylko Promo2 (Q-cycle: Feb/May/Aug/Nov)'),
    (FALSE, TRUE,  'Mar,Jun,Sept,Dec',    'single', 'Tylko Promo2 (Q-cycle: Mar/Jun/Sept/Dec)'),
    (TRUE,  TRUE,  'Jan,Apr,Jul,Oct',     'double', 'Promo + Promo2 (Jan/Apr/Jul/Oct)'),
    (TRUE,  TRUE,  'Feb,May,Aug,Nov',     'double', 'Promo + Promo2 (Feb/May/Aug/Nov)'),
    (TRUE,  TRUE,  'Mar,Jun,Sept,Dec',    'double', 'Promo + Promo2 (Mar/Jun/Sept/Dec)')
ON CONFLICT (promo_active, promo2_active, COALESCE(promo_interval, '')) DO NOTHING;

-- ---------------------------------------------------------------------
-- dim_weather - kategoryczny iloczyn kartezjański typowych kombinacji
-- 6 temp x 4 precip x 4 wind x 6 class = 576, ale realnych < 100
-- Wstawiamy najczęstsze; ETL doda brakujące przy upsercie.
-- ---------------------------------------------------------------------
WITH temp_ranges AS (
    SELECT * FROM (VALUES
        ('freezing'),  -- < 0
        ('cold'),      -- 0-5
        ('cool'),      -- 5-12
        ('mild'),      -- 12-20
        ('warm'),      -- 20-27
        ('hot')        -- > 27
    ) t(v)
), precip_categories AS (
    SELECT * FROM (VALUES
        ('none'),       -- 0
        ('light'),      -- 0-2.5 mm
        ('moderate'),   -- 2.5-10
        ('heavy')       -- > 10
    ) t(v)
), wind_categories AS (
    SELECT * FROM (VALUES
        ('calm'),    -- < 12 km/h
        ('breezy'),  -- 12-25
        ('windy'),   -- 25-50
        ('stormy')   -- > 50
    ) t(v)
), weather_classes AS (
    SELECT * FROM (VALUES
        ('clear'),
        ('cloudy'),
        ('rainy'),
        ('snowy'),
        ('foggy'),
        ('mixed')
    ) t(v)
)
INSERT INTO dwh.dim_weather (
    temp_range, precipitation_category, wind_category, weather_class,
    weather_description, is_adverse, is_pleasant
)
SELECT
    t.v, p.v, w.v, c.v,
    INITCAP(t.v) || ', ' || c.v
        || CASE WHEN p.v <> 'none' THEN ' (' || p.v || ' precip)' ELSE '' END
        || CASE WHEN w.v IN ('windy', 'stormy') THEN ', ' || w.v ELSE '' END,
    -- is_adverse: zła pogoda
    (t.v IN ('freezing','cold')
        OR p.v IN ('moderate','heavy')
        OR w.v IN ('windy','stormy')
        OR c.v IN ('snowy','rainy')),
    -- is_pleasant: dobra pogoda
    (t.v IN ('mild','warm')
        AND p.v = 'none'
        AND w.v IN ('calm','breezy')
        AND c.v IN ('clear','cloudy'))
FROM temp_ranges t
CROSS JOIN precip_categories p
CROSS JOIN wind_categories  w
CROSS JOIN weather_classes  c
WHERE NOT (
    -- Wykluczamy fizycznie absurdalne kombinacje
    (c.v = 'snowy' AND t.v IN ('warm','hot')) OR
    (c.v = 'snowy' AND p.v = 'none') OR
    (c.v = 'rainy' AND p.v = 'none') OR
    (c.v = 'clear' AND p.v IN ('moderate','heavy'))
)
ON CONFLICT (temp_range, precipitation_category, wind_category, weather_class) DO NOTHING;

-- "Unknown" jako fallback dla brakujących/błędnych odczytów
INSERT INTO dwh.dim_weather (
    temp_range, precipitation_category, wind_category, weather_class,
    weather_description, is_adverse, is_pleasant
) VALUES
    ('unknown', 'unknown', 'unknown', 'unknown', 'Unknown / no data', FALSE, FALSE)
ON CONFLICT (temp_range, precipitation_category, wind_category, weather_class) DO NOTHING;

DO $$
DECLARE v_promo INT; v_weather INT;
BEGIN
    SELECT COUNT(*) INTO v_promo   FROM dwh.dim_promo;
    SELECT COUNT(*) INTO v_weather FROM dwh.dim_weather;
    RAISE NOTICE 'dim_promo: % rows, dim_weather: % rows', v_promo, v_weather;
END $$;
