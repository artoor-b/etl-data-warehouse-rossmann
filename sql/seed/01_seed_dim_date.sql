-- =====================================================================
-- 01_seed_dim_date.sql
-- Populacja wymiaru dat 2012-01-01 do 2018-12-31 (~2557 wierszy).
-- Święta DE i ferie szkolne uzupełnia ETL z biblioteki holidays.
-- =====================================================================

INSERT INTO dwh.dim_date (
    date_key, date_actual,
    year, quarter, month, day,
    day_of_week, day_of_year, week_of_year, iso_week, iso_year,
    day_name, day_short_name, month_name, month_short_name,
    quarter_name, year_quarter, year_month,
    is_weekend, season
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INTEGER                        AS date_key,
    d                                                       AS date_actual,
    EXTRACT(YEAR    FROM d)::SMALLINT                       AS year,
    EXTRACT(QUARTER FROM d)::SMALLINT                       AS quarter,
    EXTRACT(MONTH   FROM d)::SMALLINT                       AS month,
    EXTRACT(DAY     FROM d)::SMALLINT                       AS day,
    EXTRACT(ISODOW  FROM d)::SMALLINT                       AS day_of_week,
    EXTRACT(DOY     FROM d)::SMALLINT                       AS day_of_year,
    EXTRACT(WEEK    FROM d)::SMALLINT                       AS week_of_year,
    EXTRACT(WEEK    FROM d)::SMALLINT                       AS iso_week,
    EXTRACT(ISOYEAR FROM d)::SMALLINT                       AS iso_year,
    TO_CHAR(d, 'FMDay')                                     AS day_name,
    TO_CHAR(d, 'FMDy')                                      AS day_short_name,
    TO_CHAR(d, 'FMMonth')                                   AS month_name,
    TO_CHAR(d, 'FMMon')                                     AS month_short_name,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT                    AS quarter_name,
    TO_CHAR(d, 'YYYY') || '-Q' || EXTRACT(QUARTER FROM d)::TEXT AS year_quarter,
    TO_CHAR(d, 'YYYY-MM')                                   AS year_month,
    EXTRACT(ISODOW FROM d) IN (6, 7)                        AS is_weekend,
    CASE
        WHEN EXTRACT(MONTH FROM d) IN (12, 1, 2) THEN 'Winter'
        WHEN EXTRACT(MONTH FROM d) IN (3, 4, 5)  THEN 'Spring'
        WHEN EXTRACT(MONTH FROM d) IN (6, 7, 8)  THEN 'Summer'
        ELSE 'Autumn'
    END                                                     AS season
FROM generate_series('2012-01-01'::DATE, '2018-12-31'::DATE, INTERVAL '1 day') AS gs(d)
ON CONFLICT (date_key) DO NOTHING;

-- Statystyka kontrolna
DO $$
DECLARE v_count INT;
BEGIN
    SELECT COUNT(*) INTO v_count FROM dwh.dim_date;
    RAISE NOTICE 'dim_date populated with % rows', v_count;
END $$;
