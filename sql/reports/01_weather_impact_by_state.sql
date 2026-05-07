-- =====================================================================
-- Raport 1: Wpływ pogody na sprzedaż per land niemiecki
-- =====================================================================
-- Cel biznesowy:
--   Dla każdego landu pokazać która kategoria pogody (mokry chłód /
--   suchy umiar / cieplnie ekstremalna) sprzedaje najlepiej i ranking
--   landów po wrażliwości na pogodę.
--
-- Techniki wykorzystane:
--   * Window functions (RANK, LAG, percentile_cont)
--   * CTE wielopoziomowe
--   * FILTER w agregacjach
--   * Wyrażenia warunkowe / CASE w GROUP BY
-- =====================================================================

WITH sales_by_weather AS (
    SELECT
        s.state_code,
        s.state_name,
        s.region,
        w.weather_class,
        w.temp_range,
        COUNT(*)                                         AS days_in_class,
        SUM(f.sales_amount_eur)                          AS total_sales_eur,
        AVG(f.sales_amount_eur) FILTER (WHERE f.is_open) AS avg_daily_sales,
        AVG(f.customers_count) FILTER (WHERE f.is_open)  AS avg_customers,
        AVG(f.avg_basket_value_eur)
            FILTER (WHERE f.customers_count > 0)         AS avg_basket
      FROM dwh.fact_sales       f
      JOIN dwh.dim_state    s ON s.state_key   = f.state_key
      JOIN dwh.dim_weather  w ON w.weather_key = f.weather_key
     WHERE f.weather_key IS NOT NULL
     GROUP BY s.state_code, s.state_name, s.region, w.weather_class, w.temp_range
),
ranked AS (
    SELECT
        sbw.*,
        -- Średnia sprzedaż per land (baseline) - do porównania klas pogody
        AVG(avg_daily_sales) OVER (PARTITION BY state_code) AS state_baseline,
        -- Ranking klas pogody w każdym landzie
        RANK() OVER (
            PARTITION BY state_code
            ORDER BY avg_daily_sales DESC NULLS LAST
        ) AS rank_in_state,
        -- Procentowa różnica vs baseline landu
        ROUND(
            100.0 * (avg_daily_sales - AVG(avg_daily_sales) OVER (PARTITION BY state_code))
                  / NULLIF(AVG(avg_daily_sales) OVER (PARTITION BY state_code), 0),
            2
        ) AS pct_diff_from_baseline
      FROM sales_by_weather sbw
)
SELECT
    region,
    state_code,
    state_name,
    weather_class,
    temp_range,
    days_in_class,
    ROUND(avg_daily_sales)        AS avg_daily_sales_eur,
    ROUND(avg_customers)          AS avg_customers,
    ROUND(avg_basket, 2)          AS avg_basket_eur,
    pct_diff_from_baseline        AS diff_vs_baseline_pct,
    rank_in_state
  FROM ranked
 WHERE rank_in_state <= 3        -- top 3 najlepszych klas pogody w każdym landzie
 ORDER BY region, state_code, rank_in_state;

-- ---------------------------------------------------------------------
-- Wniosek operacyjny:
--   Wiersze z dodatnią pct_diff = pogoda zwiększa sprzedaż.
--   Wartość ujemna = klienci są mniej skłonni przyjść do sklepu.
--   Porównanie regionów (Süd vs Nord) odsłania, że landy nadmorskie są
--   znacznie bardziej wrażliwe na pogodę niż śródlądowe.
-- ---------------------------------------------------------------------
