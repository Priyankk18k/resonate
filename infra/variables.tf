variable "project_id" {
  type = string
}

variable "region" {
  type    = string
  default = "us-central1"
}

variable "billing_account" {
  type        = string
  description = "Billing account ID, from: gcloud billing accounts list"
}

variable "budget_amount" {
  type        = number
  description = "Monthly budget in the currency of the billing account, for example 50 for USD or 4000 for INR"
}

variable "alert_email" {
  type = string
}

variable "alert_webhook_url" {
  type        = string
  description = "Optional Slack or Google Chat webhook"
  default     = "none"
  ephemeral   = true
}

# Members are written as user:name@example.com or group:name@example.com.
variable "analyst_members" {
  type    = set(string)
  default = []
}

variable "support_members" {
  type    = set(string)
  default = []
}

variable "engineer_members" {
  type    = set(string)
  default = []
}

variable "test_analyst_operator" {
  type        = string
  description = "Optional. Creates a test analyst that this person (user:name@example.com) can act as"
  default     = null
}

variable "image_tag" {
  type        = string
  description = "Git commit of the images. Set by deploy.sh"
}

variable "pipeline_start_date" {
  type        = string
  description = "First day of the regular schedules, YYYY-MM-DD. Set once by deploy.sh"
}

variable "history_days" {
  type        = number
  description = "Days of generated history before the start date"
  default     = 60
}

variable "orders_every_minutes" {
  type        = number
  description = "How often orders are extracted"
  default     = 30
  validation {
    condition     = contains([10, 15, 20, 30, 60], var.orders_every_minutes)
    error_message = "Use 10, 15, 20, 30 or 60."
  }
}

variable "spark_machine" {
  type        = string
  description = "Size of the temporary one-machine Spark cluster. e2-standard-4 has 4 vCPUs and 16 GB"
  default     = "e2-standard-4"
}

variable "tokenization_key_version" {
  type        = number
  description = "Raise by one to replace the tokenization key. Read docs/runbook.md first"
  default     = 1
}

variable "final_after_days" {
  type        = number
  description = "Days until a date becomes FINAL. Orders can change for 30 days"
  default     = 31
}

variable "orders_api_min_instances" {
  type        = number
  description = "Use 1 for a demo: forced order changes and chaos settings live in memory"
  default     = 0
}
