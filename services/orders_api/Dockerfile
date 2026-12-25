# Build from the repository root: docker build -f services/orders_api/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/orders_api/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/simdata services/simdata
COPY services/orders_api services/orders_api
RUN useradd --no-create-home app
USER app
# One worker: the per-token rate limit is held in memory.
CMD ["sh", "-c", "exec uvicorn --factory services.orders_api.app:from_env --host 0.0.0.0 --port ${PORT:-8080} --no-access-log"]
