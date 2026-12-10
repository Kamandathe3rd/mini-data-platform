#!/bin/bash
# ============================================================
# Read-only database user for Metabase.
# Runs automatically on Postgres's first start (empty volume), and is
# safe to run again by hand: it creates the user only if missing and
# (re)sets its password from METABASE_READER_PASSWORD in .env.
# ============================================================
set -e

psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<EOSQL
    -- Create the user only if it doesn't exist yet
    SELECT 'CREATE ROLE metabase_reader'
    WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'metabase_reader')
    \gexec
    ALTER ROLE metabase_reader WITH LOGIN PASSWORD '${METABASE_READER_PASSWORD}';
    GRANT CONNECT ON DATABASE ${POSTGRES_DB} TO metabase_reader;
    GRANT USAGE ON SCHEMA public TO metabase_reader;
    -- Tables that exist now
    GRANT SELECT ON ALL TABLES IN SCHEMA public TO metabase_reader;
    -- Tables the pipeline creates later
    ALTER DEFAULT PRIVILEGES FOR ROLE ${POSTGRES_USER} IN SCHEMA public
        GRANT SELECT ON TABLES TO metabase_reader;
EOSQL

echo "Read-only user metabase_reader is ready"
