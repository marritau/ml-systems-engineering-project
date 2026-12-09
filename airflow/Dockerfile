FROM apache/airflow:2.10.5-python3.11

COPY --chown=airflow:root dags /opt/airflow/dags
COPY --chown=airflow:root analytics /opt/airflow/analytics

ENV PYTHONPATH=/opt/airflow
