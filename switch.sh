#!/bin/bash
# Turns the platform off to save credit, and on again. Data is kept.  ./switch.sh off | on | status
set -euo pipefail
cd "$(dirname "$0")"
setting() { sed -nE "s/^$1 *= *\"([^\"]*)\".*/\1/p" infra/terraform.tfvars; }
export CLOUDSDK_CORE_PROJECT=$(setting project_id) CLOUDSDK_CORE_DISABLE_PROMPTS=1
region=$(setting region)
region=${region:-us-central1}

status() {
  echo "Airflow machine: $(gcloud compute instances list --filter=name=airflow --format='value(status)')"
  echo "File timer:      $(gcloud scheduler jobs list --location "$region" --format='value(state)')"
  echo "Spark machines:  $(clusters | wc -l | tr -d ' ')"
}
clusters() { gcloud dataproc clusters list --region "$region" --format='value(clusterName)'; }

case "${1:-}" in
  off)
    gcloud scheduler jobs pause file-generator --location "$region"
    gcloud compute instances stop airflow --zone "$region-a"
    # Airflow deletes its Spark machine after each run, but it can no longer do so once it is stopped.
    for cluster in $(clusters); do gcloud dataproc clusters delete "$cluster" --region "$region"; done
    status
    ;;
  on)
    gcloud compute instances start airflow --zone "$region-a"
    gcloud scheduler jobs resume file-generator --location "$region"
    status
    ;;
  status) status ;;
  *) echo "Usage: ./switch.sh off | on | status"; exit 1 ;;
esac
