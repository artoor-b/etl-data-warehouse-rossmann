# Runbook - uruchomienie i obsługa hurtowni

## Pierwsze uruchomienie

### 1. Pobranie danych Rossmann

```bash
# Wymagane: konto Kaggle + plik kaggle.json
brew install kaggle
mkdir -p ~/.kaggle
cp /sciezka/do/kaggle.json ~/.kaggle/
chmod 600 ~/.kaggle/kaggle.json

# Pobranie zbioru danych (~38 MB)
./scripts/download_rossmann.sh
```

### 2. Konfiguracja

```bash
cp .env.example .env

# Edytuj jeśli chcesz zmienić zakres danych lub hasła:
vim .env
```

### 3. Uruchomienie stacka

```bash
docker compose up -d

# Pierwszy start:
#   - postgres tworzy 3 bazy (~10s)
#   - dwh-bootstrap ładuje DDL i seedy (~5s)
#   - airflow-init migruje DB (~30s)
#   - airflow-webserver/scheduler gotowe (~60s)
#   - metabase startuje (~90s)

# Sprawdzenie statusu:
docker compose ps
docker compose logs -f --tail=50
```

### 4. Pierwsze załadowanie hurtowni

```bash
# Sprawdź że DDL załadowane (powinno być 6 tabel w dwh):
docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -c '\dt dwh.*'

# Sprawdź seedy:
docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -c 'SELECT COUNT(*) FROM dwh.dim_date;'    # → 2557
docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -c 'SELECT COUNT(*) FROM dwh.dim_state;'   # → 16

# Trigger DAG-a inicjalnego (~5-15 minut zależnie od cache pogody)
docker compose exec airflow-scheduler airflow dags trigger dwh_initial_load

# Status w UI: http://localhost:8080
# Login: admin / hasło: admin
```

### 5. Konfiguracja Metabase

1. Otwórz <http://localhost:3000>
2. Setup wizard: utwórz admina (email + hasło)
3. Dodaj source: Database type = PostgreSQL
   - Host: `postgres`
   - Port: `5432`
   - Database name: `rossmann_dwh`
   - Username: `rossmann`
   - Password: z `.env`
4. Po zindeksowaniu schematu - tabele w `dwh.*` są dostępne pod
   "Browse data" → "Rossmann DWH"

## Codzienne użycie

### Trigger przyrostowego ETL

```bash
# Domyślnie uruchamia się sam o 4:00 codziennie. Manualnie:
docker compose exec airflow-scheduler airflow dags trigger dwh_daily_etl

# Z parametrem - okno tygodniowe (domyślnie 7 dni):
docker compose exec airflow-scheduler airflow dags trigger dwh_daily_etl \
    --conf '{"window_days": 30}'
```

### Sprawdzenie audytu

```bash
docker compose exec postgres psql -U rossmann -d rossmann_dwh -c "
SELECT dag_id, task_id, status, rows_loaded,
       ROUND(duration_sec, 1) AS sec, start_ts
  FROM audit.etl_run_log
 WHERE start_ts > NOW() - INTERVAL '7 days'
 ORDER BY start_ts DESC LIMIT 20;
"

# Naruszenia DQ:
docker compose exec postgres psql -U rossmann -d rossmann_dwh -c "
SELECT detected_at::date, table_name, rule_name, severity, violation_count
  FROM audit.dq_violations ORDER BY detected_at DESC LIMIT 10;
"

# HWM:
docker compose exec postgres psql -U rossmann -d rossmann_dwh -c "
SELECT * FROM audit.high_water_mark;
"
```

### Uruchomienie raportów ad-hoc

```bash
docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -f /sql/reports/01_weather_impact_by_state.sql

docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -f /sql/reports/02_promo_holiday_synergy.sql

docker compose exec postgres psql -U rossmann -d rossmann_dwh \
    -f /sql/reports/03_store_cohort_performance.sql
```

## Troubleshooting

### "Brak pliku train.csv" w extract_sales

Pobranie danych nie wykonało się. Sprawdź:

```bash
ls -la data/raw/rossmann/
# Powinny być: train.csv (~38MB) i store.csv (~50KB)
```

Jeśli brak → uruchom `./scripts/download_rossmann.sh` ponownie.

### Airflow DAG-i się nie pojawiają

Sprawdź logi schedulera:

```bash
docker compose logs airflow-scheduler --tail=50

# Najczęściej: błąd importu Pythona w pluginie
# Sprawdź lokalnie:
python3 -m py_compile airflow/plugins/extractors/rossmann_extractor.py
```

### "Connection refused" do Postgresa z DAG-a

Connection ID `postgres_dwh` nie został zarejestrowany. Aktualnie ustawiamy
go przez zmienną środowiskową `AIRFLOW_CONN_POSTGRES_DWH` w docker-compose.yml.
Sprawdź:

```bash
docker compose exec airflow-scheduler airflow connections list \
    | grep postgres_dwh
```

### Open-Meteo HTTP 429 (rate limit)

Projekt ma `RATE_LIMIT_S = 1.0` (1 sekunda między wywołaniami).
Jeśli widzisz 429 - zwiększ w `airflow/plugins/extractors/openmeteo_extractor.py`.

### dwh-bootstrap nie wykonał się

Kontener kończy pracę po wczytaniu DDL/seedów. Re-run:

```bash
docker compose run --rm dwh-bootstrap
```

### Reset wszystkiego (czysty start)

```bash
docker compose down -v        # usuwa wolumen postgres_data
rm -rf airflow/logs/*
rm -rf data/raw/weather/*.json   # cache pogody
docker compose up -d
```

## Wskazówki demo na prezentacji

1. **Pokazuj Airflow UI z trwającym DAG-iem** — graf zależności jest
   wizualnie satysfakcjonujący. Najpierw odpal `dwh_initial_load`,
   potem opowiadaj o schemacie podczas ładowania.

2. **Otwórz dwa terminale**: jeden z `docker compose logs -f
   airflow-scheduler`, drugi do `psql` na hurtowni - widać w czasie
   rzeczywistym jak wiersze przybywają.

3. **Pokaż SCD2 w akcji**: `UPDATE staging.stg_rossmann_stores SET
   competition_distance = 999 WHERE store_id = 1;`, potem trigger ETL,
   pokaż że w `dim_store` są teraz dwie wersje sklepu #1
   (`SELECT * FROM dwh.dim_store WHERE store_id=1 ORDER BY scd_version`).

4. **Audit log** - po prezentacji pokaż `SELECT * FROM audit.etl_run_log
   ORDER BY run_id DESC LIMIT 10;` - widać że wszystko zalogowane,
   z czasem trwania i statusem.

5. **Raport SQL** uruchamiany live w psql - pokaż wynik raportu nr 1
   (wpływ pogody na sprzedaż).

6. **Metabase** - jeśli starczy czasu, pokaż jeden gotowy dashboard
   "Sales by weather" - efekt wizualny.
