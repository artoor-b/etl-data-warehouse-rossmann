# Hurtownia danych: Wpływ pogody na sprzedaż detaliczną Rossmann

Projekt zaliczeniowy z przedmiotu Hurtownie Danych. Implementuje pełny pipeline DWH:
zbieranie danych z dwóch niezależnych źródeł (sprzedaż detaliczna + dane pogodowe historyczne),
transformacja przez ETL w Apache Airflow, ładowanie do hurtowni w schemacie gwiazdy
(PostgreSQL) z obsługą SCD typu 2 i delty oraz raportowanie przez Metabase i SQL.

## Cel biznesowy

Analiza wpływu warunków pogodowych na sprzedaż w sieci drogerii Rossmann (1115 sklepów,
Niemcy, dane 2013-2015). Pytania badawcze:

1. Czy w dni z opadami sprzedaż spada, czy rośnie (efekt schronienia w sklepie)?
2. Jakie kategorie produktów (typ asortymentu) są najbardziej wrażliwe na pogodę?
3. Jak interakcja pogody, świąt i promocji wpływa na liczbę klientów i wartość koszyka?

## Źródła danych

| Źródło | Typ | Zakres | Forma |
|--------|-----|--------|-------|
| Rossmann Store Sales | CSV (Kaggle) | 2013-01-01 do 2015-07-31, 1115 sklepów, ~1.02M wierszy | sales + store metadata |
| Open-Meteo Historical Weather API | REST API, JSON, bez klucza | dowolny zakres dat, godzinowo | temperatura, opady, wiatr, kod pogody |
| `holidays` (Python) | biblioteka | święta państwowe DE | wzbogacenie wymiaru dat |

Sklepom Rossmanna przypisujemy deterministycznie miasta niemieckie (16 landów) - oryginalny
zbiór nie zawiera lokalizacji, więc generujemy mapowanie store_id → miasto, które jest następnie
używane do pobierania pogody z Open-Meteo. Szczegóły w `docs/data_dictionary.md`.

## Stack

- **Baza/DWH**: PostgreSQL 16 (Alpine, w kontenerze)
- **ETL**: Apache Airflow 2.10 (LocalExecutor, w kontenerze)
- **BI**: Metabase (w kontenerze) + zaawansowane SQL
- **Język ETL**: Python 3.11 (pandas, requests, SQLAlchemy, psycopg2, holidays)
- **Orkiestracja**: docker-compose

## Architektura

Pięć warstw: źródła → staging → ETL → DWH (star schema) → konsumpcja. Pełny diagram
i opis w `docs/architecture.md`.

## Wymagania (macOS)

- Docker Desktop 4.x + minimum 4 GB RAM przydzielone Dockerowi
- ~3 GB miejsca na dysku (obrazy + dane)
- Konto Kaggle dla pobrania danych Rossmanna (jednorazowo)
- Zainstalowane: `brew install kaggle` (do pobrania zbioru danych)

Wszystko inne uruchamia się w kontenerach - nie trzeba instalować lokalnie PostgreSQL,
Pythona, Airflow ani Metabase.

## Quickstart

```bash
# 1. Skonfiguruj zmienne środowiskowe
cp .env.example .env
# (domyślne wartości w .env.example są bezpieczne dla środowiska lokalnego)

# 2. Pobierz dane Rossmanna z Kaggle (potrzebujesz kaggle.json w ~/.kaggle/)
./scripts/download_rossmann.sh

# 3. Uruchom cały stack
docker compose up -d

# Pierwsze uruchomienie zajmuje ~3-5 minut (pobieranie obrazów + init Airflow + init DB)

# 4. Sprawdź status
docker compose ps

# 5. Otwórz interfejsy:
# - Airflow:  http://localhost:8080  (login: admin / hasło: admin)
# - Metabase: http://localhost:3000  (setup przy pierwszym uruchomieniu)
# - PostgreSQL: localhost:5432       (user: rossmann / pass: z .env)

# 6. Uruchom ETL ręcznie z Airflow UI lub:
docker compose exec airflow-scheduler airflow dags trigger dwh_initial_load
```

## Struktura projektu

```
hurtownia-rossmann/
├── docker-compose.yml          # Orkiestracja kontenerów
├── .env.example                # Szablon zmiennych środowiskowych
├── requirements.txt            # Zależności Python (dla testów lokalnych)
├── sql/
│   ├── ddl/                    # Definicje schematów (staging, dwh, audit)
│   ├── seed/                   # Dane referencyjne (mapowania, dim_date)
│   └── reports/                # 3 raporty SQL z różnym poziomem złożoności
├── airflow/
│   ├── dags/                   # Definicje DAG-ów
│   │   ├── dag_initial_load.py
│   │   └── dag_daily_etl.py
│   └── plugins/                # Reużywalne komponenty ETL
│       ├── extractors/         # Rossmann, Open-Meteo
│       ├── transformers/       # SCD2, agregacje, kategoryzacja pogody
│       └── loaders/            # Postgres upsert, audit logging
├── data/
│   ├── raw/rossmann/           # CSV z Kaggle
│   ├── raw/weather/            # Cache odpowiedzi API
│   └── processed/              # Pliki pośrednie
├── scripts/                    # Pomocnicze (download, init Postgres)
├── metabase/                   # Konfiguracja dashboardów
├── docs/                       # Dokumentacja techniczna
└── tests/                      # Testy transformacji
```

## Zaimplementowane elementy oceny

Ten projekt celuje we wszystkie składowe ze specyfikacji:

- ✅ **Obowiązkowe**: model gwiazdy (1 fakt + 5 wymiarów z `dim_date`), ETL z agregacją
  i transformacjami, podstawowa delta, 3 raporty
- ✅ **Zaawansowana delta + walidacje + logowanie**: HWM (high water mark),
  schemat `audit` z `etl_run_log`, `dq_violations`, idempotentne loady
- ✅ **SCD typu 2**: `dim_store` (zmieniający się dystans od konkurencji, asortyment)
- ✅ **Integracja wielu źródeł**: Rossmann CSV + Open-Meteo API + holidays library
- ✅ **Dedykowane narzędzie ETL**: Apache Airflow z DAG-ami inicjalnym i przyrostowym
- ✅ **OLAP**: zmaterializowane widoki rollupowe (hurtownia → kostki) + okna SQL
- ✅ **BI**: Metabase + 3 zaawansowane raporty SQL (window functions, CTE,
  funkcje analityczne)

## Uruchomienie ETL i odtworzenie wyników

Pełna dokumentacja w `docs/runbook.md`. W skrócie:

```bash
# Pierwszy load (bulk historyczny)
docker compose exec airflow-scheduler airflow dags trigger dwh_initial_load

# Codzienny przyrostowy load (symuluje delta - kolejne dni)
docker compose exec airflow-scheduler airflow dags trigger dwh_daily_etl

# Status w UI: http://localhost:8080
```

## Autorzy

[Imiona członków zespołu, numery indeksu]

## Licencje danych

- Rossmann Store Sales: dane konkursu Kaggle, do użytku edukacyjnego
- Open-Meteo: CC BY 4.0 ([open-meteo.com](https://open-meteo.com))
