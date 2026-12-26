#!/bin/bash
# Runs at every boot of the Airflow VM: installs Docker, reads the settings and secrets, and starts Airflow.
set -euo pipefail
umask 077
metadata() { curl -fsS -H 'Metadata-Flavor: Google' "http://metadata.google.internal/computeMetadata/v1/$1"; }
json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }

if ! docker compose version >/dev/null 2>&1; then
  apt-get update -q
  DEBIAN_FRONTEND=noninteractive apt-get install -yq docker.io docker-compose-v2
fi

project=$(metadata project/project-id)
token=$(metadata instance/service-accounts/default/token | json "['access_token']")
secret() {
  curl -fsS -H "Authorization: Bearer $token" \
    "https://secretmanager.googleapis.com/v1/projects/$project/secrets/$1/versions/latest:access" |
    json "['payload']['data']" | base64 -d
}
key=$(secret airflow-secret)
webhook=$(secret alert-webhook)
fernet=$(printf %s "$key" | sha256sum | xxd -r -p | base64 | tr '+/' '-_')
image=$(metadata instance/attributes/airflow-image)

mkdir -p /opt/airflow
cd /opt/airflow
metadata instance/attributes/compose >compose.yaml
{
  metadata instance/attributes/airflow-env
  echo
  echo "ALERT_WEBHOOK_URL=$webhook"
  echo "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:$key@postgres/airflow"
  echo "AIRFLOW__CORE__FERNET_KEY=$fernet"
  echo "AIRFLOW__API__SECRET_KEY=$key"
  echo "AIRFLOW__API_AUTH__JWT_SECRET=$key"
} >env
printf 'AIRFLOW_IMAGE=%s\nPOSTGRES_PASSWORD=%s\n' "$image" "$key" >compose.env

docker login -u oauth2accesstoken --password-stdin "https://${image%%/*}" <<<"$token"
docker compose --env-file compose.env up -d --remove-orphans
docker image prune -af
