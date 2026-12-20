resource "azurerm_databricks_workspace" "energy" {
  name                = "dbw-swiss-energy-dev"
  resource_group_name = azurerm_resource_group.energy.name
  location            = azurerm_resource_group.energy.location
  sku                 = "premium"

  managed_resource_group_name = "rg-dbw-swiss-energy-managed-dev"

  tags = local.common_tags
}

resource "azurerm_databricks_access_connector" "energy" {
  name                = "ac-dbw-swiss-energy-dev"
  resource_group_name = azurerm_resource_group.energy.name
  location            = azurerm_resource_group.energy.location

  identity {
    type = "SystemAssigned"
  }

  tags = local.common_tags
}