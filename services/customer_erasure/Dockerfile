# Build from the repository root: docker build -f services/customer_erasure/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/customer_erasure/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/customer_erasure services/customer_erasure
COPY contracts contracts
COPY sql/tables.yaml sql/tables.yaml
COPY warehouse/__init__.py warehouse/tables.py warehouse/
RUN useradd --no-create-home app
USER app
ENTRYPOINT ["python", "-m", "services.customer_erasure.main"]
