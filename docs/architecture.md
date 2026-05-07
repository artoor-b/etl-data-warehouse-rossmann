# Architektura hurtowni danych

## Cel biznesowy

Wsparcie analityczne dla decyzji biznesowych w sieci Rossmann poprzez integrację
danych operacyjnych (sprzedaż, klienci, promocje) z kontekstem zewnętrznym
(pogoda, święta państwowe). Hurtownia odpowiada na pytania:

- W jaki sposób kategoria pogody (temperatura × opady) wpływa na sprzedaż?
- Czy efekty pogodowe są jednolite w całych Niemczech, czy zmienne regionalnie?
- Jak interakcja pogody, świąt federalnych i promocji wpływa na koszyk klienta?
- Które sklepy są nadwrażliwe na pogodę (kandydaci do strategii hedgingowych)?

## Pięć warstw architektury

### 1. Źródła danych (`sources`)

| Źródło | Forma | Wolumen | Częstotliwość |
|--------|-------|---------|---------------|
| Rossmann Store Sales | CSV (Kaggle) | 1 017 209 wierszy sprzedaży + 1 115 sklepów | jednorazowo |
| Open-Meteo Archive API | JSON, REST | ~25 miast × 942 dni = 23 550 wierszy | per call |
| `holidays` (PyPI) | biblioteka Python | ~80-150 wierszy/rok DE | jednorazowo |

Trzy źródła o różnej naturze (statyczny CSV, dynamiczne API, biblioteka kodu)
celowo - pokazują integrację heterogenicznych danych.

### 2. Staging (`staging.*`)

Schemat staging zawiera tabele 1:1 ze źródłami, bez transformacji biznesowych.
Każda tabela ma kolumny `_ingested_at`, `_source_file` lub `_api_call_id`
(audyt pochodzenia danych). Ekstraktory ładują tu dane raw - rozdzielenie warstw
pozwala niezależnie debugować ekstrakcję (czy dane "weszły" do hurtowni)
i transformację (czy zostały poprawnie zmapowane).

Tabele staging:

- `stg_rossmann_sales` - dzienna sprzedaż per sklep
- `stg_rossmann_stores` - metadane 1115 sklepów
- `stg_store_city_mapping` - deterministyczne store_id → miasto DE
- `stg_weather_daily` - dzienne agregaty pogody per miasto (Open-Meteo)
- `stg_de_holidays` - święta państwowe DE (federalne + regionalne)
- `ref_german_cities` - słownik 25 miast (nazwa, lat, lon, populacja)

### 3. ETL (Apache Airflow)

Dwa DAG-i:

- **`dwh_initial_load`** — pełny bulk historyczny, uruchamiany ręcznie raz.
  Zakres dat (2 lata) z `.env` `INITIAL_LOAD_START_DATE` /
  `INITIAL_LOAD_END_DATE`.
- **`dwh_daily_etl`** — przyrostowy, uruchamiany codziennie o 4:00.
  Wczytuje okno N dni od HWM (high water mark).

Każdy DAG składa się z 8-10 tasków powiązanych zależnościami; każdy task
jest opakowany w `audit_run` (context manager) który loguje start/koniec
do `audit.etl_run_log` z metrykami (wiersze ekstrahowane/załadowane/odrzucone).

#### Komponenty ETL (Python plugins)

```
airflow/plugins/
├── db_utils.py                    # PostgresHook, audyt, HWM, DQ
├── extractors/
│   ├── rossmann_extractor.py      # CSV → staging (chunkowane)
│   ├── openmeteo_extractor.py     # API + cache + retry exponential
│   └── holidays_extractor.py      # holidays lib → staging + dim_date
├── transformers/
│   ├── store_city_mapper.py       # hash(store_id) → CDF miast
│   └── weather_categorizer.py     # bucketing temp/precip/wind/code
└── loaders/
    ├── dim_loader.py              # SCD2 dla dim_store, upsert dim_weather
    └── fact_loader.py             # join + insert do fact_sales
```

### 4. Hurtownia danych (`dwh.*`) - schemat gwiazdy

#### Tabela faktów

`fact_sales` - ziarno (grain): jeden wiersz per (sklep, dzień). 1.017M wierszy
po pełnym załadowaniu, klucz złożony `(date_key, store_key)`.

Miary aditywne:

- `sales_amount_eur`
- `customers_count`

Miary semi-aditywne (uśredniane):

- `avg_basket_value_eur` (computed: sales/customers, GENERATED column)
- Atrybuty pogody: `avg_temperature_c`, `total_precipitation_mm`, `max_wind_kmh`

Degenerate dimensions (atrybuty silnie powiązane z faktem):

- `state_holiday_type` ('a' public, 'b' Easter, 'c' Christmas)
- `is_school_holiday`, `is_open`

#### Wymiary

| Wymiar | Kardynalność | SCD | Klucz biznesowy | Klucz hurtowniany |
|--------|--------------|-----|-----------------|-------------------|
| `dim_date` | 2557 | Type 0 | `date_actual` | `date_key` (YYYYMMDD INT) |
| `dim_store` | ~1115+ | **Type 2** | `store_id` | `store_key` (BIGSERIAL) |
| `dim_weather` | ~100-450 | Type 1 (upsert) | (4 atrybuty kategoryczne) | `weather_key` |
| `dim_promo` | 8 | Type 1 (seed) | (3 atrybuty) | `promo_key` |
| `dim_state` | 16 | Type 1 (seed) | `state_code` | `state_key` |

Spełniamy wymóg minimum: 1 fakt + 3 wymiary (w tym `dim_date`). Mamy ich 5.

#### SCD Type 2 dla `dim_store`

Śledzimy zmiany atrybutów które mogą się zmieniać w czasie życia sklepu:

- `assortment` (basic/extra/extended)
- `competition_distance_bucket` (<500m, 500m-1km, ...)
- `promo2_active`
- `promo_interval`

Hash MD5 powyższych atrybutów (`scd_change_hash`) służy do detekcji zmian.
Algorytm w `loaders/dim_loader.py::load_dim_store_scd2`:

1. Dla każdego store_id ze stagingu liczymy hash atrybutów
2. Jeśli brak rekordu w `dim_store` → INSERT (scd_version=1, is_current=TRUE)
3. Jeśli aktualna wersja ma inny hash:
   - UPDATE starej wersji: `is_current=FALSE`, `scd_end_date=eff_date-1`
   - INSERT nowej: `scd_version=stara+1`, `is_current=TRUE`, `scd_start_date=eff_date`

Indeks `uq_dim_store_current ON (store_id) WHERE is_current=TRUE` gwarantuje
że tylko jedna wersja jest aktualna per sklep.

Fakty w `fact_sales` referują konkretną wersję (przez `store_key`) - co pozwala
analizować wydajność sklepu w kontekście stanu obowiązującego w danym dniu.

### 5. Konsumpcja - raporty i BI

#### OLAP - zmaterializowane widoki

Pre-agregaty odświeżane na końcu każdego ETL przez funkcję
`dwh.refresh_all_materialized_views()`:

- `mv_sales_state_day` - sprzedaż dzienna na poziomie landu
- `mv_weather_impact_monthly` - kostka OLAP wpływ pogody × miesiąc

Funkcja używa REFRESH MATERIALIZED VIEW CONCURRENTLY (z fallbackiem dla
pierwszego runa).

#### Raporty SQL

Trzy zaawansowane raporty SQL w `sql/reports/`, każdy demonstruje inne
techniki analityczne:

1. **`01_weather_impact_by_state.sql`** — window functions (RANK,
   percentile_cont), CTE wielopoziomowe, FILTER w agregacjach. Pokazuje top 3
   klasy pogody w każdym landzie z procentową różnicą vs baseline.

2. **`02_promo_holiday_synergy.sql`** — GROUPING SETS, LAG/LEAD
   (M/M i Y/Y delta), interakcja dwóch wymiarów (promocja × dzień świąteczny).

3. **`03_store_cohort_performance.sql`** — self-join na wersjach SCD2,
   NTILE (decyle), `percentile_cont` (rozkład per segment).

#### BI - Metabase

Metabase czyta bezpośrednio z `dwh.*` (głównie z MV dla wydajności).
Dashboard z 5 wykresami zdefiniowany w README → pierwsze uruchomienie wymaga
ręcznego skonfigurowania connection w UI Metabase.

## Decyzje projektowe

### Dlaczego PostgreSQL a nie dedykowana hurtownia (Snowflake/BigQuery)?

- Lokalny development w kontenerach - brak kosztów chmury
- Pełen MVP - PostgreSQL ma window functions, GROUPING SETS, MV, partycjonowanie
- Skala 1M wierszy nie wymaga MPP

### Dlaczego Airflow a nie SSIS / Talend / Pentaho?

- Apache Airflow uruchamia się natywnie na macOS w Dockerze, SSIS wymaga
  Windowsa albo VM-ki
- Python jako pierwszy obywatel - wygodne testowanie ekstraktorów lokalnie
- Decorator API (TaskFlow) jest czytelne i mniej "magiczne" niż XCom-y

### Dlaczego deterministic mapping store→city, a nie losowe?

- Powtarzalność - ten sam projekt na różnych maszynach daje identyczne wyniki
- Stabilność HWM - re-run ETL nie generuje "fałszywej delty"
- Hash MD5(store_id) % 10000 / 10000.0 → CDF miast po populacji

### Wybór ziarna fact_sales

Najmniejsze ziarno dostępne w danych źródłowych (sklep × dzień). Można by
agregować do (sklep × tydzień), ale stracilibyśmy ranliwy efekt święto/promocja.
Większa kardynalność (sklep × dzień × produkt) niedostępna - brak danych
o produktach w zbiorze Rossmanna.

### Pogoda jako wymiar kategoryczny + miary w fakcie

Hybryda: w `dim_weather` mamy bucket'y (do drill-down/filtra), a w `fact_sales`
trzymamy dodatkowo wartości numeryczne (`avg_temperature_c` itd.) - bo
agregacje "średnia temperatura ważona sprzedażą" są wygodniejsze bezpośrednio
z faktu niż przez join.

## Obsługa delty (high water mark)

Tabela `audit.high_water_mark` (PK: `(source_name, target_table)`)
przechowuje datę ostatnio załadowanego wiersza. Logika:

```text
extract_sales:
    HWM ← get_high_water_mark('rossmann_csv', 'staging.stg_rossmann_sales')
    if HWM:
        WHERE sale_date > HWM
    else:
        TRUNCATE staging  # initial load
```

Po udanym `load_fact_sales` HWM jest aktualizowane do `MAX(date_actual)`
z nowo załadowanych faktów - nie ze stagingu - co gwarantuje że re-run po
awarii wcześniejszego taska nie traci spójności.

`fact_sales` ma `ON CONFLICT (date_key, store_key) DO UPDATE` - idempotencja
zapewnia że ten sam dzień można załadować ponownie bez duplikatów.

## Walidacja danych (Data Quality)

Trzy reguły walidowane przy ładowaniu fact_sales (`fact_loader.py`):

| Reguła | Severity | Akcja | Logowane do |
|--------|----------|-------|-------------|
| `sales >= 0` | warn | wiersz odrzucony (nie idzie do faktu) | `audit.dq_violations` |
| `is_open=1 AND sales=0` | info | wiersz wchodzi (anomalia, nie błąd) | `audit.dq_violations` |
| `store_id musi być w dim_store (current)` | error | wiersz odrzucony | `audit.dq_violations` |

Każde naruszenie z licznikiem i sample_keys (JSONB) - operator widzi
co/ile/dlaczego wypadło.

## Logowanie i monitoring

`audit.etl_run_log` - jeden wiersz per task, zawiera:

- Czas trwania (computed: `end_ts - start_ts`)
- Status (running/success/failed)
- Wszystkie liczniki (extracted/loaded/rejected/updated)
- Pełny stack trace błędu (`error_traceback`)

Plus `audit.row_counts` - snapshot liczności tabel po każdym runie z `delta_vs_previous`.
Pozwala alertować gdy któraś tabela "zniknie" (delta = -N → regresja).
