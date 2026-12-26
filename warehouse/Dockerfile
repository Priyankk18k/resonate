# Creates the warehouse tables. Build from the repository root.
FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir pyyaml==6.0.5 google-cloud-storage==3.18.2 google-cloud-bigquery==3.47.2
COPY services/__init__.py services/
COPY services/common services/common
COPY spark/__init__.py spark/batches.py spark/
COPY sql sql
COPY warehouse warehouse
RUN useradd --no-create-home app
USER app
ENTRYPOINT ["python", "-m", "warehouse.load"]
