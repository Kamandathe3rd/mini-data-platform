-- Runs ONCE, the first time Postgres starts with an empty volume.
-- sales_dw is created automatically from POSTGRES_DB in .env.
-- Extra databases for the other services:
CREATE DATABASE airflow;   -- Airflow's own bookkeeping (Phase 1, Step 4)
CREATE DATABASE metabase;  -- Metabase's own settings   (Phase 1, Step 5)