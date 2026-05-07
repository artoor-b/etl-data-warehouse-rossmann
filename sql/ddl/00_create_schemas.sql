-- =====================================================================
-- 00_create_schemas.sql
-- Tworzy schematy logiczne hurtowni:
--   audit   - logowanie, monitoring, walidacje
--   staging - surowe dane z extractorów (1:1 ze źródłami)
--   dwh     - schemat gwiazdy (warstwa konsumpcji)
-- =====================================================================

CREATE EXTENSION IF NOT EXISTS pgcrypto;  -- gen_random_uuid() dla audit
CREATE EXTENSION IF NOT EXISTS pg_trgm;   -- indeksy podobieństwa nazw

CREATE SCHEMA IF NOT EXISTS audit;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dwh;

COMMENT ON SCHEMA audit   IS 'Logowanie ETL, walidacje data quality, high water marks';
COMMENT ON SCHEMA staging IS 'Surowe dane z systemów źródłowych - landing zone';
COMMENT ON SCHEMA dwh     IS 'Schemat gwiazdy: dim_* + fact_* + materialized views';

-- Domyślne uprawnienia: właściciel bazy ma pełen dostęp,
-- search_path ustawiamy żeby nieliczne zapytania bez prefiksu trafiały do dwh
ALTER DATABASE rossmann_dwh SET search_path TO dwh, staging, audit, public;
