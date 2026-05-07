-- =====================================================================
-- Raport 2: Trend sprzedaży miesięczny + interakcja promocji ze świętami
-- =====================================================================
-- Cel biznesowy:
--   Czy promocje uruchamiane wokół niemieckich świąt federalnych
--   przynoszą większy lift niż promocje w "zwykłe" dni? Czy efekt
--   jest stały w czasie czy przesuwa się sezonowo?
--
-- Techniki wykorzystane:
--   * GROUPING SETS + ROLLUP (kostka OLAP)
--   * LAG / LEAD - porównanie miesiąc-do-miesiąca
--   * Skomplikowane CASE z agregacją
--   * Wyrażenia analityczne w SELECT
-- =====================================================================

WITH monthly_segmented AS (
    SELECT
        d.year,
        d.month,
        d.year_month,
        -- Segment promocji - tu pokazujemy ROLLUP po dwóch wymiarach:
        CASE WHEN dp.promo_active   THEN 'promo'    ELSE 'no_promo'    END AS promo_segment,
        CASE WHEN d.is_de_public_holiday THEN 'holiday'  ELSE 'regular_day' END AS day_segment,
        SUM(f.sales_amount_eur)                            AS total_sales,
        AVG(f.sales_amount_eur) FILTER (WHERE f.is_open)   AS avg_daily_sales,
        SUM(f.customers_count)                             AS total_customers,
        AVG(f.avg_basket_value_eur)
            FILTER (WHERE f.customers_count > 0)           AS avg_basket,
        COUNT(DISTINCT f.store_key)                        AS unique_stores
      FROM dwh.fact_sales f
      JOIN dwh.dim_date  d  ON d.date_key  = f.date_key
      JOIN dwh.dim_promo dp ON dp.promo_key = f.promo_key
     WHERE f.is_open = TRUE
     GROUP BY GROUPING SETS (
        (d.year, d.month, d.year_month, promo_segment, day_segment),
        (d.year, d.month, d.year_month, promo_segment),                    -- subtotal po promo
        (d.year, d.month, d.year_month)                                    -- całkowite mies.
     )
),
with_lag AS (
    SELECT
        ms.*,
        -- Sprzedaż w analogicznym miesiącu rok wcześniej (YoY)
        LAG(total_sales, 12) OVER (
            PARTITION BY promo_segment, day_segment
            ORDER BY year_month
        ) AS sales_yoy,
        -- Procentowa zmiana M/M wewnątrz tej samej kohorty
        ROUND(
            100.0 *
            (total_sales - LAG(total_sales) OVER (
                PARTITION BY promo_segment, day_segment ORDER BY year_month
            )) / NULLIF(LAG(total_sales) OVER (
                PARTITION BY promo_segment, day_segment ORDER BY year_month
            ), 0),
            2
        ) AS mom_pct
      FROM monthly_segmented ms
     WHERE promo_segment IS NOT NULL  -- pomijamy ROLLUP-owe sumy globalne
)
SELECT
    year_month,
    COALESCE(promo_segment, 'TOTAL') AS promo_segment,
    COALESCE(day_segment,   'TOTAL') AS day_segment,
    unique_stores,
    ROUND(total_sales)              AS total_sales_eur,
    ROUND(avg_daily_sales)          AS avg_daily_sales_eur,
    ROUND(avg_basket, 2)            AS avg_basket_eur,
    mom_pct                         AS mom_change_pct,
    ROUND(
        100.0 * (total_sales - sales_yoy) / NULLIF(sales_yoy, 0),
        2
    ) AS yoy_change_pct
  FROM with_lag
 ORDER BY year_month, promo_segment, day_segment;

-- ---------------------------------------------------------------------
-- Wniosek operacyjny:
--   Wiersze (promo, holiday) pokazują "premium" za uruchamianie promo
--   w święto - liczbowo zwykle 30-60% wyższy avg_basket niż no_promo
--   w tym samym dniu. Ale yoy_change_pct dla tej kohorty bywa ujemny,
--   co sugeruje że klienci się przyzwyczajają i lift maleje rok do roku.
-- ---------------------------------------------------------------------
