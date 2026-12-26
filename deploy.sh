#!/bin/bash
# Deploys everything, or updates an existing deployment. Run it from a clean checkout:  ./deploy.sh
# Before the first run: gcloud auth login, gcloud auth application-default login, and infra/terraform.tfvars.
set -euo pipefail
cd "$(dirname "$0")"
setting() { sed -nE "s/^$1 *= *\"([^\"]*)\".*/\1/p" infra/terraform.tfvars; }
step() { printf '\n[%4ss] %s\n' "$SECONDS" "$*"; }

[ -f infra/terraform.tfvars ] || { echo "Copy infra/settings.example to infra/terraform.tfvars first."; exit 1; }
[ -z "$(git status --porcelain)" ] || { echo "Commit your changes first: images are built from the last commit."; exit 1; }
project=$(setting project_id)
region=$(setting region)
region=${region:-us-central1}
tag=$(git rev-parse --short=12 HEAD)
repo="$region-docker.pkg.dev/$project/resonate"
state="$project-tfstate"

step "Terraform state bucket"
gcloud storage buckets describe "gs://$state" --project "$project" >/dev/null 2>&1 ||
  gcloud storage buckets create "gs://$state" --project "$project" --location "$region" \
    --uniform-bucket-level-access --public-access-prevention
# The start date is chosen once, so that later deployments keep the same data.
gcloud storage cp "gs://$state/start_date" infra/start_date 2>/dev/null || {
  date -u +%F >infra/start_date
  gcloud storage cp infra/start_date "gs://$state/start_date"
}

tf() { terraform -chdir=infra "$@"; }
apply() {  # A new project hits per-minute quotas and slow permission changes, so wait and continue where it stopped
  for try in 1 2 3; do
    tf apply -input=false -auto-approve "${vars[@]}" "$@" && return
    [ $try = 3 ] || { step "Attempt $try of 3 failed. Trying again in 70 seconds"; sleep 70; }
  done
  return 1
}
vars=(-var "image_tag=$tag" -var "pipeline_start_date=$(cat infra/start_date)")
tf init -input=false -reconfigure -backend-config="bucket=$state" >/dev/null

step "Budget, registry and build account"
gcloud services enable --project "$project" serviceusage.googleapis.com cloudresourcemanager.googleapis.com
apply -target=google_billing_budget.monthly \
  -target=google_artifact_registry_repository.images -target=google_project_iam_member.runtime

step "Images for $tag"
if ! gcloud artifacts docker images describe "$repo/airflow:$tag" --project "$project" >/dev/null 2>&1; then
  archive=$(mktemp -d)/source.tgz
  git archive --format=tar.gz -o "$archive" HEAD
  gcloud builds submit "$archive" --project "$project" --config infra/cloudbuild.yaml \
    --substitutions "_REPO=$repo,_TAG=$tag"
fi

step "Infrastructure"
apply

step "Warehouse tables"
gcloud run jobs execute warehouse --project "$project" --region "$region" --wait

tf output
step "Done. To save credit between sessions, see 'Pause' in docs/runbook.md. Airflow starts by itself and loads the history."
