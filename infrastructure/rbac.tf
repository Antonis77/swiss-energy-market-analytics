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