# Słownik danych

## Schemat `dwh.*` (warstwa konsumpcji)

### `dwh.dim_date`

Kalendarz 2012-01-01 do 2018-12-31 (2557 dni). Type 0 (statyczny).

| Kolumna | Typ | Opis |
|---------|-----|------|
| `date_key` | INTEGER PK | YYYYMMDD - łatwe joinowanie z literałami |
| `date_actual` | DATE UNIQUE | data kanoniczna |
| `year`, `quarter`, `month`, `day` | SMALLINT | składowe daty |
| `day_of_week` | SMALLINT | 1=pon, 7=ndz (ISO) |
| `iso_week`, `iso_year` | SMALLINT | tydzień ISO i rok ISO |
| `day_name`, `month_name` | VARCHAR | "Monday", "July" |
| `quarter_name`, `year_quarter`, `year_month` | VARCHAR | "Q3", "2014-Q3", "2014-07" |
| `is_weekend` | BOOLEAN | sobota/niedziela |
| `is_de_public_holiday` | BOOLEAN | święto federalne DE (z `holidays` library) |
| `holiday_name` | VARCHAR | nazwa święta (multi: "; "-separated) |
| `season` | VARCHAR | Winter/Spring/Summer/Autumn |

### `dwh.dim_store`

SCD Type 2. Każda zmiana atrybutu śledzonego (assortment, competition_distance_bucket,
promo2_active, promo_interval) tworzy nową wersję.

| Kolumna | Typ | Opis |
|---------|-----|------|
| `store_key` | BIGSERIAL PK | klucz hurtowniany |
| `store_id` | INTEGER | klucz biznesowy (z Rossmanna) |
| `store_type` | VARCHAR(2) | a/b/c/d - typ struktury sklepu |
| `assortment` | VARCHAR(2) | a/b/c |
| `assortment_description` | VARCHAR | basic/extra/extended |
| `competition_distance_m` | NUMERIC | dystans od konkurencji (metry) |
| `competition_distance_bucket` | VARCHAR | <500m, 500m-1km, 1-3km, 3-10km, >10km |
| `competition_open_since` | DATE | obliczone z miesiąca+roku |
| `has_competition` | BOOLEAN | czy w ogóle jest konkurencja w pobliżu |
| `promo2_active` | BOOLEAN | sklep w cyklicznej promocji 2 |
| `promo2_since` | DATE | obliczone z ISO week+year |
| `promo_interval` | VARCHAR(64) | np. 'Jan,Apr,Jul,Oct' |
| `city` | VARCHAR | nazwa miasta (z mapowania) |
| `state_key` | SMALLINT | FK → dim_state |
| `latitude`, `longitude` | NUMERIC | dla mapowania pogody |
| **SCD2:** | | |
| `scd_start_date` | DATE | od kiedy obowiązuje wersja |
| `scd_end_date` | DATE | NULL = aktualna |
| `is_current` | BOOLEAN | TRUE dla 1 wersji per store_id |
| `scd_version` | INTEGER | numer wersji (1, 2, ...) |
| `scd_change_hash` | TEXT | MD5 atrybutów - detekcja zmian |
| `scd_change_reason` | VARCHAR | initial_version / attribute_change |

### `dwh.dim_weather`

Kombinacje kategoryczne pogody. Type 1 z upsertem (insert nowych przy ETL).

| Kolumna | Typ | Wartości |
|---------|-----|----------|
| `weather_key` | BIGSERIAL PK | klucz hurtowniany |
| `temp_range` | VARCHAR | freezing(<0)/cold(0-5)/cool(5-12)/mild(12-20)/warm(20-27)/hot(>27) |
| `precipitation_category` | VARCHAR | none(0)/light(<2.5mm)/moderate(<10)/heavy(≥10) |
| `wind_category` | VARCHAR | calm(<12km/h)/breezy(<25)/windy(<50)/stormy(≥50) |
| `weather_class` | VARCHAR | clear/cloudy/rainy/snowy/foggy/mixed (z WMO code) |
| `is_adverse` | BOOLEAN | utrudnia wyjście z domu |
| `is_pleasant` | BOOLEAN | sprzyja zakupom plenerowym |

Klucz naturalny: 4 atrybuty kategoryczne razem.

### `dwh.dim_promo`

8 kombinacji promocji. Type 1, statyczny.

| Kolumna | Typ | Opis |
|---------|-----|------|
| `promo_key` | SMALLSERIAL PK | klucz hurtowniany |
| `promo_active` | BOOLEAN | dzienna promocja aktywna |
| `promo2_active` | BOOLEAN | promo2 (kwartalna) aktywna |
| `promo_interval` | VARCHAR | NULL lub np. 'Jan,Apr,Jul,Oct' |
| `promo_intensity` | VARCHAR | none/single/double |

### `dwh.dim_state`

16 niemieckich landów. Type 1, statyczny.

| Kolumna | Typ | Opis |
|---------|-----|------|
| `state_key` | SMALLSERIAL PK | klucz hurtowniany |
| `state_code` | VARCHAR(4) | BY, NW, BW, ... |
| `state_name` | VARCHAR | Bayern, Nordrhein-Westfalen, ... |
| `region` | VARCHAR | Süd, Nord, Ost, West, Mitte |
| `population_mln` | NUMERIC | populacja w milionach |
| `is_city_state` | BOOLEAN | Berlin/Hamburg/Bremen |

### `dwh.fact_sales`

Grain: jeden wiersz = jeden dzień handlowy w jednym sklepie.

PK złożony: `(date_key, store_key)`. Po pełnym załadowaniu ~1 017 209 wierszy.

| Kolumna | Typ | Opis |
|---------|-----|------|
| `sales_key` | BIGSERIAL | surrogate (do referencji w błędach) |
| **FK do wymiarów:** | | |
| `date_key` | INTEGER FK | → dim_date |
| `store_key` | BIGINT FK | → dim_store (konkretna wersja SCD2!) |
| `weather_key` | BIGINT FK | → dim_weather |
| `promo_key` | SMALLINT FK | → dim_promo |
| `state_key` | SMALLINT FK | → dim_state (denormalizacja - szybsze raporty) |
| **Degenerate dimensions:** | | |
| `state_holiday_type` | VARCHAR(2) | 'a' public, 'b' Easter, 'c' Christmas, NULL=brak |
| `is_school_holiday` | BOOLEAN | ferie szkolne (per data, per land) |
| `is_open` | BOOLEAN | sklep otwarty (część dni 0) |
| **Miary biznesowe:** | | |
| `sales_amount_eur` | NUMERIC(12,2) | dzienna sprzedaż |
| `customers_count` | INTEGER | liczba klientów |
| `avg_basket_value_eur` | NUMERIC(8,2) GENERATED | sales/customers |
| **Miary pogodowe (denorm):** | | |
| `avg_temperature_c`, `min_temperature_c`, `max_temperature_c` | NUMERIC | temperatura °C |
| `total_precipitation_mm` | NUMERIC | opady mm |
| `max_wind_kmh` | NUMERIC | max prędkość wiatru |
| `weather_code` | INTEGER | WMO code |
| **Audit:** | | |
| `etl_run_id` | BIGINT FK | → audit.etl_run_log |
| `load_timestamp` | TIMESTAMPTZ | kiedy wiersz załadowany |
| `source_system` | VARCHAR | 'rossmann_csv+open_meteo' |

## Schemat `staging.*` (warstwa raw)

### `staging.stg_rossmann_sales`

1:1 z `train.csv` Rossmanna. Auto-PK = brak (mogą być duplikaty z różnych
ekstrakcji - rozróżniane przez `_ingested_at`). 1 017 209 wierszy.

### `staging.stg_rossmann_stores`

1:1 z `store.csv`. 1115 wierszy. Pełen refresh przy każdym ETL.

### `staging.stg_store_city_mapping`

Generowany przez `transformers/store_city_mapper.py`. Deterministycznie
przypisuje store_id do miasta DE używając hash(store_id) + CDF wag populacji.

### `staging.stg_weather_daily`

Dzienne agregaty pogody z Open-Meteo per (city, weather_date). Idempotent
upsert na PK (city, state_code, weather_date).

### `staging.stg_de_holidays`

Święta DE (federalne + 16 landów). Pełen refresh - generowane z biblioteki
`holidays`. Federalne mają `state_code = NULL`.

### `staging.ref_german_cities`

Słownik 25 miast: nazwa, lat/lon, populacja, waga (do losowania w mapowaniu).

## Schemat `audit.*` (logowanie i monitoring)

### `audit.etl_run_log`

Każde uruchomienie taska ETL = 1 wiersz. Status, metryki, traceback przy błędzie.
Podstawa do troubleshooting i SLO (czas trwania per task).

### `audit.dq_violations`

Naruszenia reguł walidacji (sales >= 0, FK do dim_store, ...). Każde z licznikiem
i sample_keys (JSONB) - operator widzi konkretne wiersze.

### `audit.high_water_mark`

`(source_name, target_table) → last_loaded_date`. Klucz w obsłudze delty -
co ekstrahować przy następnym runie.

### `audit.row_counts`

Snapshot liczności tabel po każdym ETL z `delta_vs_previous` - regression
detection (jeśli liczność spada, jest alert).

## Materialized views (kostki OLAP)

### `dwh.mv_sales_state_day`

Pre-agregat: `(date_key, state_key) → totals`. Wsparcie dla dashboardów
regionalnych.

### `dwh.mv_weather_impact_monthly`

Pre-agregat: `(year, month, weather_class, temp_range, precipitation_category)
→ totals`. Wsparcie raportu nr 1 (wpływ pogody).

Odświeżane przez `dwh.refresh_all_materialized_views()` na końcu każdego
DAG-a (REFRESH MATERIALIZED VIEW CONCURRENTLY z fallbackiem).
