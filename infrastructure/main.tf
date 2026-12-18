resource "azurerm_resource_group" "energy" {
  name     = local.resource_group_name
  location = var.location
  tags     = local.common_tags
}