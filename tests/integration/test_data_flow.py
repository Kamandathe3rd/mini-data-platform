"""
End-to-end data-flow test for the RUNNING platform:

    MinIO (ingestion) -> Airflow (processing) -> PostgreSQL (storage)
    -> Metabase (API check)

Needs the whole stack up (docker compose up -d --wait). Skipped unless
RUN_INTEGRATION=1, so the quick unit-test run stays quick.

Run from the project root:
    PowerShell:  $env:RUN_INTEGRATION = "1"; pytest tests/integration -v
    Linux / CI:  RUN_INTEGRATION=1 pytest tests/integration -v

Logins come from .env (or from environment variables in CI).
Each run uploads one NEW file, so it adds ~480 orders to the dashboard.
"""

import os
import time

import boto3
import psycopg
import pytest
import requests

from generate_sales import (
    generate_rows, load_env_file, upload_to_minio, write_csv,
)

pytestmark = pytest.mark.skipif(
    os.environ.get("RUN_INTEGRATION") != "1",
    reason="set RUN_INTEGRATION=1 to test the running stack")

AIRFLOW_URL = os.environ.get("AIRFLOW_URL", "http://localhost:8080")
METABASE_URL = os.environ.get("METABASE_URL", "http://localhost:3000")
MINIO_URL = os.environ.get("MINIO_URL", "http://localhost:9000")
PIPELINE_TIMEOUT = int(os.environ.get("PIPELINE_TIMEOUT", "600"))
DAG_ID = "sales_pipeline"
METABASE_DB_NAME = "Rwanda Sales DW"
OFFICIAL_PAYMENTS = {"MTN MoMo", "Airtel Money", "Card", "Cash on Delivery"}
SEED = 2026


# ---------------------------------------------------------------------
# Fixtures: shared set-up, run once for the whole file (scope="module")
# ---------------------------------------------------------------------
@pytest.fixture(scope="module")
def env():
    """Logins from .env; environment variables win (CI)."""
    load_env_file()
    return os.environ


@pytest.fixture(scope="module")
def uploaded(env, tmp_path_factory):
    """Generate a seeded file, upload it, and work out the answer key."""
    rows, dirty = generate_rows(row_count=500, dirty_rate=0.08, seed=SEED)
    path = write_csv(rows, tmp_path_factory.mktemp("data"))
    key = upload_to_minio(path, MINIO_URL)
    rejected = (dirty["missing_order_id"] + dirty["bad_quantity"]
                + dirty["price_not_a_number"] + dirty["date_not_a_date"])
    return {
        "key": key,
        "file_name": path.name,
        "rows_read": len(rows),
        "duplicates_dropped": dirty["duplicate_row"],
        "rows_rejected": rejected,
        "rows_loaded": 500 - rejected,
    }


def postgres(env):
    """Connect as the read-only user: the test never needs to write."""
    return psycopg.connect(
        host="localhost", port=int(env.get("POSTGRES_HOST_PORT", "5432")),
        dbname=env["POSTGRES_DB"],
        user="metabase_reader", password=env["METABASE_READER_PASSWORD"])


def airflow_headers(env):
    """Log in to Airflow's API and return the auth header."""
    response = requests.post(
        f"{AIRFLOW_URL}/auth/token", timeout=30,
        json={"username": env["AIRFLOW_ADMIN_USER"],
              "password": env["AIRFLOW_ADMIN_PASSWORD"]})
    response.raise_for_status()
    return {"Authorization": f"Bearer {response.json()['access_token']}"}


def wait_for_dag(dag_url, headers):
    """On a fresh stack the DAG appears a little after Airflow is up."""
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if requests.get(dag_url, headers=headers, timeout=30).ok:
            return
        time.sleep(5)
    pytest.fail(f"DAG {DAG_ID} did not appear in Airflow within 180s")


def find_load_log_row(env, file_name):
    """The file's row in sales_load_log, or None if not loaded yet."""
    try:
        with postgres(env) as conn:
            return conn.execute(
                "SELECT rows_read, duplicates_dropped, rows_rejected, "
                "rows_loaded FROM sales_load_log WHERE source_file = %s",
                (file_name,)).fetchone()
    except psycopg.errors.UndefinedTable:
        return None  # fresh stack: the DAG hasn't created the tables yet


@pytest.fixture(scope="module")
def load_log_row(env, uploaded):
    """Unpause + trigger the DAG, then wait until the file is loaded."""
    headers = airflow_headers(env)
    dag_url = f"{AIRFLOW_URL}/api/v2/dags/{DAG_ID}"
    wait_for_dag(dag_url, headers)
    requests.patch(dag_url, json={"is_paused": False}, headers=headers,
                   timeout=30).raise_for_status()
    requests.post(f"{dag_url}/dagRuns", json={"logical_date": None},
                  headers=headers, timeout=30).raise_for_status()

    deadline = time.monotonic() + PIPELINE_TIMEOUT
    while time.monotonic() < deadline:
        row = find_load_log_row(env, uploaded["file_name"])
        if row:
            return dict(zip(["rows_read", "duplicates_dropped",
                             "rows_rejected", "rows_loaded"], row))
        time.sleep(10)
    pytest.fail(f"{uploaded['file_name']} was not loaded within "
                f"{PIPELINE_TIMEOUT}s - check the sales_pipeline DAG")


# ---------------------------------------------------------------------
# The four stages, in order
# ---------------------------------------------------------------------
def test_1_minio_receives_the_file(uploaded):
    assert uploaded["key"] == f"incoming/{uploaded['file_name']}"


def test_2_airflow_moves_the_file(env, uploaded, load_log_row):
    s3 = boto3.client(
        "s3", endpoint_url=MINIO_URL, region_name="us-east-1",
        aws_access_key_id=env["MINIO_ROOT_USER"],
        aws_secret_access_key=env["MINIO_ROOT_PASSWORD"])
    bucket = env["MINIO_BUCKET"]

    def exists(key):
        return s3.list_objects_v2(Bucket=bucket, Prefix=key)["KeyCount"] > 0

    # The DAG moves the file just AFTER committing the load, so allow a
    # few seconds between "row in the load log" and "file in processed/"
    processed_key = f"processed/{uploaded['file_name']}"
    deadline = time.monotonic() + 60
    while not (exists(processed_key) and not exists(uploaded["key"])):
        if time.monotonic() > deadline:
            pytest.fail("file was loaded but not moved to processed/ "
                        "within 60s")
        time.sleep(2)


def test_3_postgres_has_the_expected_rows(env, uploaded, load_log_row):
    expected = {name: uploaded[name] for name in load_log_row}
    assert load_log_row == expected

    with postgres(env) as conn:
        count, payments, bad_quantities = conn.execute(
            "SELECT COUNT(*), array_agg(DISTINCT payment_method), "
            "COUNT(*) FILTER (WHERE quantity <= 0) "
            "FROM sales WHERE source_file = %s",
            (uploaded["file_name"],)).fetchone()
    assert count == uploaded["rows_loaded"]
    assert set(payments) <= OFFICIAL_PAYMENTS
    assert bad_quantities == 0


def metabase_session(env):
    """Log in to Metabase (doing the first-time setup if needed)."""
    props = requests.get(f"{METABASE_URL}/api/session/properties",
                         timeout=30).json()
    email = env["METABASE_ADMIN_EMAIL"]
    password = env["METABASE_ADMIN_PASSWORD"]
    if not props.get("has-user-setup"):
        setup = {
            "token": props["setup-token"],
            "user": {"first_name": "CI", "last_name": "Admin",
                     "email": email, "password": password,
                     "site_name": "Mini Data Platform"},
            "prefs": {"site_name": "Mini Data Platform",
                      "allow_tracking": False},
        }
        response = requests.post(f"{METABASE_URL}/api/setup", json=setup,
                                 timeout=60)
    else:
        response = requests.post(f"{METABASE_URL}/api/session", timeout=30,
                                 json={"username": email,
                                       "password": password})
    response.raise_for_status()
    return {"X-Metabase-Session": response.json()["id"]}


def metabase_database_id(env, headers):
    """Find the sales_dw connection, or create it (fresh CI stack)."""
    body = requests.get(f"{METABASE_URL}/api/database", headers=headers,
                        timeout=30).json()
    databases = body["data"] if isinstance(body, dict) else body
    for database in databases:
        if database["name"] == METABASE_DB_NAME:
            return database["id"]
    new_database = {
        "engine": "postgres",
        "name": METABASE_DB_NAME,
        "details": {"host": "postgres", "port": 5432,
                    "dbname": env["POSTGRES_DB"],
                    "user": "metabase_reader",
                    "password": env["METABASE_READER_PASSWORD"],
                    "ssl": False},
    }
    response = requests.post(f"{METABASE_URL}/api/database",
                             json=new_database, headers=headers, timeout=120)
    response.raise_for_status()
    return response.json()["id"]


def test_4_metabase_api_sees_the_same_rows(env, uploaded, load_log_row):
    headers = metabase_session(env)
    database_id = metabase_database_id(env, headers)
    query = ("SELECT COUNT(*) FROM sales WHERE source_file = "
             f"'{uploaded['file_name']}'")
    native_query = {"database": database_id, "type": "native",
                    "native": {"query": query}}
    response = requests.post(f"{METABASE_URL}/api/dataset",
                             json=native_query, headers=headers, timeout=60)
    response.raise_for_status()
    result = response.json()
    assert "error" not in result, result.get("error")
    assert result["data"]["rows"][0][0] == uploaded["rows_loaded"]
