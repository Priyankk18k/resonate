# Build from the repository root: docker build -f services/orders_extractor/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/orders_extractor/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/orders_extractor services/orders_extractor
RUN useradd --no-create-home app
USER app
ENTRYPOINT ["python", "-m", "services.orders_extractor.main"]
