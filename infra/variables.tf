variable "project_id" {
  description = "Google Cloud project that hosts the platform."
  type        = string
}

variable "region" {
  description = "Region for all regional resources."
  type        = string
  default     = "us-central1"
}

variable "billing_account_id" {
  description = "Billing account that the budget watches."
  type        = string
}

variable "budget_amount" {
  description = "Monthly budget, in the billing account's currency."
  type        = number
  default     = 4000
}

variable "budget_currency" {
  description = "Currency of the billing account."
  type        = string
  default     = "INR"
}

variable "alert_email" {
  description = "Address that receives budget and pipeline alerts."
  type        = string
}

variable "operator_member" {
  description = "IAM member (for example user:someone@gmail.com) allowed to act as the analyst and support test identities."
  type        = string
}
