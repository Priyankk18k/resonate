output "service_urls" {
  value = { for name, s in google_cloud_run_v2_service.service : name => s.uri }
}

output "airflow" {
  value = "gcloud compute ssh airflow --project ${var.project_id} --zone ${var.region}-a --tunnel-through-iap -- -L 8080:localhost:8080"
}
