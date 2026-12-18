resource "azurerm_eventhub_namespace" "energy" {
  name                = "ehns-swiss-energy-dev"
  location            = azurerm_resource_group.energy.location
  resource_group_name = azurerm_resource_group.energy.name

  sku                  = "Standard"
  capacity             = 1
  auto_inflate_enabled = false

  minimum_tls_version = "1.2"

  tags = local.common_tags
}

resource "azurerm_eventhub" "measurements" {
  name              = "energy-measurements"
  namespace_id      = azurerm_eventhub_namespace.energy.id
  partition_count   = 2
  message_retention = 1
}

data "azurerm_client_config" "current" {}