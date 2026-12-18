variable "subscription_id" {
  description = "Azure subscription ID"
  type        = string
}

variable "location" {
  description = "Azure deployment region"
  type        = string
  default     = "Switzerland North"
}

variable "project_name" {
  description = "Project identifier"
  type        = string
  default     = "swiss-energy-analytics"
}

variable "environment" {
  description = "Deployment environment"
  type        = string
  default     = "dev"
}