# Build from the repository root: docker build -f services/pii_lookup/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/pii_lookup/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/pii_lookup services/pii_lookup
RUN useradd --no-create-home app
USER app
CMD ["sh", "-c", "exec uvicorn --factory services.pii_lookup.app:from_env --host 0.0.0.0 --port ${PORT:-8080} --no-access-log"]
