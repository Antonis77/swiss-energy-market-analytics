resource "azurerm_role_assignment" "eventhub_sender" {
  scope                = azurerm_eventhub.measurements.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "eventhub_receiver" {
  scope                = azurerm_eventhub.measurements.id
  role_definition_name = "Azure Event Hubs Data Receiver"
  principal_id         = data.azurerm_client_config.current.object_id
}

resource "azurerm_role_assignment" "function_eventhub_sender" {
  scope                = azurerm_eventhub.measurements.id
  role_definition_name = "Azure Event Hubs Data Sender"
  principal_id         = azurerm_function_app_flex_consumption.ingestion.identity[0].principal_id
}

resource "azurerm_role_assignment" "databricks_storage_contributor" {
  scope                = azurerm_storage_account.energy.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_databricks_access_connector.energy.identity[0].principal_id
}

resource "azurerm_role_assignment" "function_bronze_contributor" {
  scope                = "${azurerm_storage_account.energy.id}/blobServices/default/containers/${azurerm_storage_data_lake_gen2_filesystem.bronze.name}"
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_function_app_flex_consumption.ingestion.identity[0].principal_id
}