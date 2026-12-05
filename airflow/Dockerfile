# Airflow + the ETL code. Build context = project root.
FROM apache/airflow:slim-3.4.0-python3.12

USER root
RUN mkdir -p /opt/etl /opt/etl-venv /opt/airflow/auth \
 && chown airflow:0 /opt/etl /opt/etl-venv /opt/airflow/auth
USER airflow

# Drivers for Airflow's own metadata database, at the versions Airflow tested
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
      psycopg2-binary asyncpg \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-3.12.txt"

# The ETL libraries get their own environment: Airflow pins its own
# SQLAlchemy, so installing both together would break one of them.
COPY requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/etl-venv \
 && /opt/etl-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# .dockerignore keeps .env and data/ out of the image
COPY --chown=airflow:0 . /opt/etl
