#!/bin/bash
# =====================================================================
# Inicjalizacja wielu baz danych w jednym kontenerze PostgreSQL.
# Uruchamiany automatycznie przez postgres entrypoint przy pierwszym starcie
# (montowany do /docker-entrypoint-initdb.d/).
#
# Tworzy bazy zdefiniowane w POSTGRES_MULTIPLE_DATABASES (przecinkowo).
# Domyślny user (POSTGRES_USER) dostaje pełne uprawnienia do każdej z nich.
# =====================================================================
set -e
set -u

create_database() {
    local database=$1
    echo "  Creating database '$database'..."
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "postgres" <<-EOSQL
        CREATE DATABASE "$database";
        GRANT ALL PRIVILEGES ON DATABASE "$database" TO "$POSTGRES_USER";
EOSQL
}

if [ -n "${POSTGRES_MULTIPLE_DATABASES:-}" ]; then
    echo "Multi-database init: $POSTGRES_MULTIPLE_DATABASES"
    for db in $(echo "$POSTGRES_MULTIPLE_DATABASES" | tr ',' ' '); do
        create_database "$db"
    done
    echo "Multi-database init complete."
fi
