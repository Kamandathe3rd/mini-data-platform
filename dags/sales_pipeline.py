"""
Sales pipeline DAG: MinIO -> clean -> PostgreSQL.

Every 5 minutes:
  1. create_tables       make sure the sales tables exist (idempotent)
  2. wait_for_new_files  detect CSVs in <bucket>/incoming/ (skip if none)
  3. list_new_files      list them
  4. process_file        one task PER FILE: read -> clean -> load -> move
  5. report              log the totals for this run

Connections and the bucket name come from environment variables set in
docker-compose.yml (from .env): no passwords in this file.
"""

import logging
from datetime import datetime, timedelta
from io import StringIO

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor
from airflow.providers.common.sql.operators.sql import (
    SQLExecuteQueryOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task

from sales_utils.cleaning import CLEAN_COLUMNS, clean_sales, read_raw_csv

log = logging.getLogger(__name__)

MINIO_CONN_ID = "minio_s3"
POSTGRES_CONN_ID = "sales_dw"
INCOMING_PREFIX = "incoming/"
PROCESSED_PREFIX = "archive/"   # DELIBERATE BUG for the CI demo

# Upsert: a re-loaded order updates its row instead of duplicating it
UPSERT_SALES_SQL = f"""
    INSERT INTO sales ({", ".join(CLEAN_COLUMNS)})
    VALUES ({", ".join(["%s"] * len(CLEAN_COLUMNS))})
    ON CONFLICT (order_id) DO UPDATE SET
        {", ".join(f"{c} = EXCLUDED.{c}" for c in CLEAN_COLUMNS[1:])},
        loaded_at = now()
"""

INSERT_LOG_SQL = """
    INSERT INTO sales_load_log
        (source_file, rows_read, duplicates_dropped, rows_rejected,
         rows_loaded)
    VALUES (%(source_file)s, %(rows_read)s, %(duplicates_dropped)s,
            %(rows_rejected)s, %(rows_loaded)s)
"""


def load_to_postgres(clean, stats):
    """Load clean rows + one log row in ONE transaction (all or nothing)."""
    rows = list(clean.astype(object).itertuples(index=False, name=None))
    hook = PostgresHook(postgres_conn_id=POSTGRES_CONN_ID)
    with hook.get_conn() as conn, conn.cursor() as cursor:
        if rows:
            cursor.executemany(UPSERT_SALES_SQL, rows)
        # Re-processing a file replaces its log row instead of adding one
        cursor.execute("DELETE FROM sales_load_log WHERE source_file = %s",
                       (stats["source_file"],))
        cursor.execute(INSERT_LOG_SQL, stats)
    # Leaving the "with conn" block commits; an error rolls back


@dag(
    dag_id="sales_pipeline",
    description="Detect new sales CSVs in MinIO, clean them, load Postgres",
    schedule="*/5 * * * *",
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_runs=1,  # never two runs fighting over the same file
    default_args={"retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["sales", "minio", "postgres"],
)
def sales_pipeline():
    create_tables = SQLExecuteQueryOperator(
        task_id="create_tables",
        conn_id=POSTGRES_CONN_ID,
        sql="sql/create_sales_tables.sql",
    )

    # Detect: wait up to 4 minutes for at least one CSV in incoming/.
    # No file -> "skipped" (not failed), and the next run tries again.
    wait_for_new_files = S3KeySensor(
        task_id="wait_for_new_files",
        aws_conn_id=MINIO_CONN_ID,
        bucket_name="{{ var.value.sales_bucket }}",
        bucket_key=f"{INCOMING_PREFIX}*.csv",
        wildcard_match=True,
        mode="reschedule",
        poke_interval=30,
        timeout=4 * 60,
        soft_fail=True,
    )

    @task
    def list_new_files():
        """Return the keys of all CSVs waiting in incoming/."""
        bucket = Variable.get("sales_bucket")
        keys = S3Hook(aws_conn_id=MINIO_CONN_ID).list_keys(
            bucket_name=bucket, prefix=INCOMING_PREFIX) or []
        files = sorted(key for key in keys if key.endswith(".csv"))
        log.info("Found %d new file(s): %s", len(files), files)
        return files

    @task
    def process_file(key):
        """Read -> clean -> load -> move one file. Safe to retry."""
        bucket = Variable.get("sales_bucket")
        s3 = S3Hook(aws_conn_id=MINIO_CONN_ID)
        file_name = key.removeprefix(INCOMING_PREFIX)

        raw = read_raw_csv(StringIO(s3.read_key(key, bucket_name=bucket)))
        clean, stats = clean_sales(raw, source_file=file_name)
        load_to_postgres(clean, stats)

        # Only after a successful load: move the file out of incoming/
        s3.copy_object(source_bucket_key=key,
                       dest_bucket_key=f"{PROCESSED_PREFIX}{file_name}",
                       source_bucket_name=bucket, dest_bucket_name=bucket)
        s3.delete_objects(bucket=bucket, keys=[key])

        log.info("%s: read %d -> %d duplicates dropped -> %d rejected %s "
                 "-> %d loaded", file_name, stats["rows_read"],
                 stats["duplicates_dropped"], stats["rows_rejected"],
                 stats["reject_reasons"], stats["rows_loaded"])
        return stats

    @task
    def report(all_stats):
        """Log the totals for this run."""
        all_stats = list(all_stats)
        totals = {name: sum(s[name] for s in all_stats)
                  for name in ("rows_read", "duplicates_dropped",
                               "rows_rejected", "rows_loaded")}
        log.info("Run summary: %d file(s), %s", len(all_stats), totals)
        return totals

    files = list_new_files()
    results = process_file.expand(key=files)
    create_tables >> wait_for_new_files >> files
    report(results)


sales_pipeline()
