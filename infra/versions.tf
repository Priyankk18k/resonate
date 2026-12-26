terraform {
  required_version = ">= 1.11"
  backend "gcs" {}
  required_providers {
    google  = { source = "hashicorp/google", version = "8.12.0" }
    archive = { source = "hashicorp/archive", version = "2.8.1" }
    random  = { source = "hashicorp/random", version = "3.9.1" }
  }
}

provider "google" {
  project               = var.project_id
  region                = var.region
  billing_project       = var.project_id
  user_project_override = true
}
