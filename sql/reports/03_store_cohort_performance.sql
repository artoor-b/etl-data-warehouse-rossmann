-- =====================================================================
-- Raport 3: Wydajność sklepów - kohorty SCD2 + percentyle
-- =====================================================================
-- Cel biznesowy:
--   Wykryć sklepy które po zmianie atrybutu (np. asortyment, dystans
--   od konkurencji) skokowo zmieniły wydajność. Wykorzystujemy fakt że
--   dim_store przechowuje historię wersji i fact_sales referuje
--   konkretną wersję (przez store_key, nie store_id).
--
-- Techniki wykorzystane:
--   * Self-join na wersjach SCD2
--   * percentile_cont / percentile_disc (rozkład sprzedaży)
--   * NTILE - decyle wydajności
--   * COALESCE dla brzegowych przypadków SCD2 (NULL scd_end_date)
-- =====================================================================

WITH store_versions AS (
    -- Z każdej wersji SCD2 sklepu liczymy uśrednioną sprzedaż dzienną
    -- w okresie obowiązywania tej wersji
    SELECT
        ds.store_id,
        ds.store_key,
        ds.scd_version,
        ds.assortment_description,
        ds.competition_distance_bucket,
        ds.scd_start_date,
        COALESCE(ds.scd_end_date, CURRENT_DATE) AS scd_end_date,
        COUNT(*) FILTER (WHERE f.is_open)                         AS open_days,
        AVG(f.sales_amount_eur)
            FILTER (WHERE f.is_open AND f.sales_amount_eur > 0)   AS avg_daily_sales,
        SUM(f.sales_amount_eur)                                   AS total_sales,
        AVG(f.customers_count)
            FILTER (WHERE f.is_open AND f.customers_count > 0)    AS avg_customers
      FROM dwh.dim_store ds
      JOIN dwh.fact_sales f ON f.store_key = ds.store_key
      JOIN dwh.dim_date  d  ON d.date_key  = f.date_key
     WHERE d.date_actual BETWEEN ds.scd_start_date
                              AND COALESCE(ds.scd_end_date, CURRENT_DATE)
     GROUP BY ds.store_id, ds.store_key, ds.scd_version,
              ds.assortment_description, ds.competition_distance_bucket,
              ds.scd_start_date, ds.scd_end_date
),
percentiles AS (
    SELECT
        assortment_description,
        competition_distance_bucket,
        COUNT(*)                                                   AS stores_in_segment,
        percentile_cont(0.50) WITHIN GROUP (ORDER BY avg_daily_sales) AS p50_sales,
        percentile_cont(0.90) WITHIN GROUP (ORDER BY avg_daily_sales) AS p90_sales,
        percentile_cont(0.10) WITHIN GROUP (ORDER BY avg_daily_sales) AS p10_sales,
        AVG(avg_daily_sales)                                       AS mean_sales
      FROM store_versions
     WHERE open_days > 30                  -- tylko wersje z wystarczającą próbą
     GROUP BY assortment_description, competition_distance_bucket
),
decile_per_store AS (
    SELECT
        sv.*,
        NTILE(10) OVER (
            PARTITION BY sv.assortment_description, sv.competition_distance_bucket
            ORDER BY sv.avg_daily_sales
        ) AS sales_decile,
        -- Czy ten sklep miał poprzednią wersję? Jeśli tak - jaka była różnica?
        LAG(avg_daily_sales) OVER (
            PARTITION BY sv.store_id ORDER BY sv.scd_version
        ) AS prev_version_sales,
        CASE WHEN sv.scd_version > 1
             THEN ROUND(
                 100.0 * (sv.avg_daily_sales -
                          LAG(sv.avg_daily_sales) OVER
                            (PARTITION BY sv.store_id ORDER BY sv.scd_version))
                       / NULLIF(LAG(sv.avg_daily_sales) OVER
                            (PARTITION BY sv.store_id ORDER BY sv.scd_version), 0),
                 2)
        END AS pct_change_after_scd_event
      FROM store_versions sv
)
SELECT
    d.store_id,
    d.scd_version,
    d.scd_start_date,
    d.scd_end_date,
    d.assortment_description,
    d.competition_distance_bucket,
    d.open_days,
    ROUND(d.avg_daily_sales)               AS avg_daily_sales_eur,
    d.sales_decile,
    -- Wskazuje sklepy które po zmianie atrybutu wzrosły/spadły o >20%
    d.pct_change_after_scd_event,
    -- Kontekst segmentu (ten sam asortyment + dystans)
    ROUND(p.p10_sales)                     AS segment_p10,
    ROUND(p.p50_sales)                     AS segment_p50,
    ROUND(p.p90_sales)                     AS segment_p90,
    p.stores_in_segment
  FROM decile_per_store d
  LEFT JOIN percentiles p
         ON p.assortment_description       = d.assortment_description
        AND p.competition_distance_bucket  = d.competition_distance_bucket
 WHERE d.scd_version > 1                                       -- tylko sklepy z historią zmian
    OR d.sales_decile IN (1, 10)                               -- skrajne decyle (top/bottom 10%)
 ORDER BY d.store_id, d.scd_version;

-- ---------------------------------------------------------------------
-- Wniosek operacyjny:
--   Wiersze z |pct_change_after_scd_event| > 20% wskazują sklepy
--   "podatne na interwencję" - zmiana asortymentu lub bliższa konkurencja
--   wywołała znaczący skok wydajności. Decyle 10 (best-in-class) i 1
--   (worst-in-class) w obrębie tego samego segmentu pomagają dobierać
--   benchmark do porównań.
-- ---------------------------------------------------------------------
