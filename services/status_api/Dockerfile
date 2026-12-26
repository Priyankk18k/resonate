# Build from the repository root: docker build -f services/status_api/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/status_api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/status_api services/status_api
RUN useradd --no-create-home app
USER app
CMD ["sh", "-c", "exec uvicorn --factory services.status_api.app:from_env --host 0.0.0.0 --port ${PORT:-8080} --no-access-log"]
