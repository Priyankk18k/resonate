#!/bin/bash
# Deletes everything deploy.sh created, including all data.  ./teardown.sh
set -euo pipefail
cd "$(dirname "$0")"
project=$(sed -nE 's/^project_id *= *"([^"]*)".*/\1/p' infra/terraform.tfvars)
state="$project-tfstate"
read -rp "This deletes all data in project '$project'. Type the project ID to continue: " answer
[ "$answer" = "$project" ] || { echo "Cancelled."; exit 1; }
terraform -chdir=infra init -input=false -reconfigure -backend-config="bucket=$state" >/dev/null
terraform -chdir=infra destroy -input=false -auto-approve -var image_tag=none -var "pipeline_start_date=$(cat infra/start_date)"
gcloud storage rm -r "gs://$state"
rm -f infra/start_date
