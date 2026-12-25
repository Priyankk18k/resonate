# Build from the repository root: docker build -f services/file_generator/Dockerfile .
FROM python:3.12-slim
WORKDIR /app
COPY services/file_generator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/__init__.py services/
COPY services/common services/common
COPY services/simdata services/simdata
COPY services/file_generator services/file_generator
RUN useradd --no-create-home app
USER app
ENTRYPOINT ["python", "-m", "services.file_generator.main"]
