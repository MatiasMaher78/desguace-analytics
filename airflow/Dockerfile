# Imagen de Airflow para desguace-analytics.
#
# Dos entornos aislados en la misma imagen:
#   - Airflow 3.4.1 tal como viene en la imagen oficial (con sus constraints).
#   - /opt/desguace-venv con las dependencias fijadas del proyecto (requirements.txt: dbt,
#     pandas, duckdb...). El DAG solo lanza /opt/desguace-venv/bin/python pipeline.py --step ...
#
# Contexto de build: la raíz del repo (ver .dockerignore: solo entra requirements.txt).
FROM apache/airflow:3.4.1-python3.12

USER root
RUN mkdir -p /opt/desguace-venv && chown airflow:0 /opt/desguace-venv
USER airflow

COPY requirements.txt /tmp/requirements-desguace.txt
RUN python -m venv /opt/desguace-venv \
 && /opt/desguace-venv/bin/pip install --no-cache-dir --disable-pip-version-check \
        -r /tmp/requirements-desguace.txt
