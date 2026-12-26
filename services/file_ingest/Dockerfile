# Build from the repository root: docker build -f services/file_ingest/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/file_ingest/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY contracts contracts
COPY services/__init__.py services/
COPY services/common services/common
COPY services/file_ingest services/file_ingest
RUN useradd --no-create-home app
USER app
ENTRYPOINT ["python", "-m", "services.file_ingest.main"]
