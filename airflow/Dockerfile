# Airflow with the DAGs and the code they share with the services. Build from the repository root.
FROM apache/airflow:3.4.1-python3.12
ENV PYTHONPATH=/opt/airflow/app
COPY contracts /opt/airflow/app/contracts
COPY services/__init__.py /opt/airflow/app/services/
COPY services/common /opt/airflow/app/services/common
COPY spark/__init__.py spark/batches.py /opt/airflow/app/spark/
COPY sql /opt/airflow/app/sql
COPY warehouse /opt/airflow/app/warehouse
COPY dags /opt/airflow/dags
