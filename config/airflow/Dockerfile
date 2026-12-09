# ============================================================
# Custom Airflow image = official image + our pinned extras
# Built by docker-compose.yml (Phase 1) and by CI (Phase 4)
# ============================================================
FROM apache/airflow:3.4.0-python3.12

# Copy the list of extra Python packages into the image
COPY requirements.txt /requirements.txt

# Install them. Pinning apache-airflow too stops pip from
# changing Airflow's own version while installing the extras.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /requirements.txt