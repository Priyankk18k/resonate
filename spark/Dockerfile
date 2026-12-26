# Dataproc Serverless mounts Spark and Java into this image. Build from the repository root.
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends procps tini libjemalloc2 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir pyyaml==6.0.5 google-cloud-storage==3.18.2 google-cloud-secret-manager==2.34.0
ENV PYSPARK_PYTHON=/usr/local/bin/python PYTHONPATH=/app
WORKDIR /app
COPY contracts contracts
COPY services/__init__.py services/
COPY services/common services/common
COPY spark spark
RUN groupadd -g 1099 spark && useradd -u 1099 -g 1099 -d /home/spark -m spark
USER spark
