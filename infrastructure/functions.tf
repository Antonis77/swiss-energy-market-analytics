resource "azurerm_storage_account" "functions" {
  name                = "stswissenergyfuncdev"
  resource_group_name = azurerm_resource_group.energy.name
  location            = azurerm_resource_group.energy.location

  account_kind             = "StorageV2"
  account_tier             = "Standard"
  account_replication_type = "LRS"

  is_hns_enabled                  = false
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"

  tags = local.common_tags
}

resource "azurerm_storage_container" "function_deployment" {
  name                  = "function-deployment"
  storage_account_id    = azurerm_storage_account.functions.id
  container_access_type = "private"
}

resource "azurerm_service_plan" "functions" {
  name                = "asp-swiss-energy-dev"
  resource_group_name = azurerm_resource_group.energy.name
  location            = azurerm_resource_group.energy.location

  os_type  = "Linux"
  sku_name = "FC1"

  tags = local.common_tags
}


resource "azurerm_function_app_flex_consumption" "ingestion" {

  name                = "func-swiss-energy-dev"
  resource_group_name = azurerm_resource_group.energy.name
  location            = azurerm_resource_group.energy.location

  service_plan_id = azurerm_service_plan.functions.id

  storage_container_type     = "blobContainer"
  storage_container_endpoint = "${azurerm_storage_account.functions.primary_blob_endpoint}${azurerm_storage_container.function_deployment.name}"

  storage_authentication_type = "StorageAccountConnectionString"
  storage_access_key          = azurerm_storage_account.functions.primary_access_key

  runtime_name    = "python"
  runtime_version = "3.12"

  maximum_instance_count = 40
  instance_memory_in_mb  = 512

  https_only = true

  identity {
    type = "SystemAssigned"
  }

  site_config {
    application_insights_connection_string = azurerm_application_insights.energy.connection_string

    cors {
      allowed_origins = ["https://portal.azure.com"]
    }
  }

  tags = local.common_tags

  app_settings = {
    APP_ENVIRONMENT        = "azure"
    ENTSOE_BASE_URL        = "https://web-api.tp.entsoe.eu/api"
    EVENTHUB_NAMESPACE     = "${azurerm_eventhub_namespace.energy.name}.servicebus.windows.net"
    EVENTHUB_NAME          = azurerm_eventhub.measurements.name
    ENERGY_STORAGE_ACCOUNT = azurerm_storage_account.energy.name
  }

  lifecycle {
    ignore_changes = [
      app_settings["ENTSOE_API_TOKEN"]
    ]
  }
}