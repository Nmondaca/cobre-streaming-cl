terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 7.0"
    }
  }

  # Estado local por ahora (está en .gitignore). Para trabajo en equipo, migrar a un backend GCS.
}

provider "google" {
  project = var.project_id
  region  = var.region
}
