locals {
  resource_group_name = "rg-${var.project_name}-${var.environment}"

  common_tags = {
    environment = var.environment
    project     = var.project_name
  }
}