#!/bin/bash
# =============================================================================
# Data Platform - PostgreSQL Initialization Script
# Creates databases and users for Airflow, Lakekeeper, Superset, OpenMetadata,
# Keycloak (optional), and legacy Hive Metastore (optional, if password set).
# Idempotent: safe to re-run; checks existence before creating users/databases.
# =============================================================================

set -euo pipefail

for required_var in AIRFLOW_DB_PASSWORD SUPERSET_DB_PASSWORD OPENMETADATA_DB_PASSWORD; do
    if [ -z "${!required_var:-}" ]; then
        echo "ERROR: ${required_var} environment variable is required" >&2
        exit 1
    fi
done

ensure_db_and_role() {
    local db_name="$1"
    local role_name="$2"
    local role_password="$3"

    if [[ ! "${db_name}" =~ ^[a-z_][a-z0-9_]*$ ]] || [[ ! "${role_name}" =~ ^[a-z_][a-z0-9_]*$ ]]; then
        echo "ERROR: unsafe PostgreSQL identifier '${db_name}' / '${role_name}'" >&2
        exit 1
    fi

    echo "Creating database '${db_name}' and role '${role_name}' (idempotent)..."
    psql -v ON_ERROR_STOP=1 \
        -v db_name="${db_name}" \
        -v role_name="${role_name}" \
        -v role_password="${role_password}" \
        --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-'EOSQL'
        SELECT format('CREATE USER %I WITH PASSWORD %L', :'role_name', :'role_password')
        WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = :'role_name')\gexec
        SELECT format('CREATE DATABASE %I OWNER %I', :'db_name', :'role_name')
        WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = :'db_name')\gexec
        GRANT ALL PRIVILEGES ON DATABASE :"db_name" TO :"role_name";
EOSQL

    psql -v ON_ERROR_STOP=1 \
        -v role_name="${role_name}" \
        --username "$POSTGRES_USER" --dbname "${db_name}" <<-'EOSQL'
        GRANT ALL ON SCHEMA public TO :"role_name";
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO :"role_name";
        ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON SEQUENCES TO :"role_name";
EOSQL
}

ensure_db_and_role "airflow" "airflow" "${AIRFLOW_DB_PASSWORD}"
ensure_db_and_role "superset" "superset" "${SUPERSET_DB_PASSWORD}"
ensure_db_and_role "openmetadata" "openmetadata" "${OPENMETADATA_DB_PASSWORD}"

if [ -n "${LAKEKEEPER_DB_PASSWORD:-}" ]; then
    ensure_db_and_role "lakekeeper" "lakekeeper" "${LAKEKEEPER_DB_PASSWORD}"
fi

if [ -n "${KEYCLOAK_DB_PASSWORD:-}" ]; then
    ensure_db_and_role "keycloak" "keycloak" "${KEYCLOAK_DB_PASSWORD}"
fi

if [ -n "${HIVE_METASTORE_DB_PASSWORD:-}" ]; then
    ensure_db_and_role "hive_metastore" "hive" "${HIVE_METASTORE_DB_PASSWORD}"
fi

echo "Database initialization complete!"
