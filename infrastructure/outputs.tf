output "resource_group_name" {
  description = "Name of the Azure resource group"
  value       = azurerm_resource_group.energy.name
}

output "resource_group_id" {
  description = "Azure resource group ID"
  value       = azurerm_resource_group.energy.id
}

output "resource_group_location" {
  description = "Azure resource group location"
  value       = azurerm_resource_group.energy.location
}

output "databricks_workspace_name" {
  value = azurerm_databricks_workspace.energy.name
}

output "databricks_workspace_url" {
  value = azurerm_databricks_workspace.energy.workspace_url
}

output "databricks_workspace_id" {
  value = azurerm_databricks_workspace.energy.workspace_id
}