terraform {
  required_version = ">= 1.10"

  required_providers {
    azurerm = {
      source  = "hashicorp/azurerm"
      version = "~> 4.0"
    }

    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.0"
    }
  }
}


provider "azurerm" {
  features {}

  subscription_id = var.subscription_id

  resource_provider_registrations = "none"
}

provider "databricks" {
  host                        = "https://${azurerm_databricks_workspace.energy.workspace_url}"
  azure_workspace_resource_id = azurerm_databricks_workspace.energy.id
  auth_type                   = "azure-cli"
}