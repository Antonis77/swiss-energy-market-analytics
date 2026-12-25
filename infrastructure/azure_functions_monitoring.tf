resource "azurerm_log_analytics_workspace" "energy" {
  name                = "law-swiss-energy-dev"
  location            = azurerm_resource_group.energy.location
  resource_group_name = azurerm_resource_group.energy.name

  sku               = "PerGB2018"
  retention_in_days = 30

  tags = local.common_tags
}

resource "azurerm_application_insights" "energy" {
  name                = "appi-swiss-energy-dev"
  location            = azurerm_resource_group.energy.location
  resource_group_name = azurerm_resource_group.energy.name

  application_type = "web"
  workspace_id     = azurerm_log_analytics_workspace.energy.id

  tags = local.common_tags
}