resource "databricks_storage_credential" "energy" {
  name = "sc_swiss_energy_dev"

  azure_managed_identity {
    access_connector_id = azurerm_databricks_access_connector.energy.id
  }

  comment = "Managed identity for Swiss Energy Analytics storage"

  depends_on = [
    azurerm_role_assignment.databricks_storage_contributor
  ]
}

resource "databricks_external_location" "bronze" {
  name = "el_swiss_energy_bronze"

  url = "abfss://${azurerm_storage_data_lake_gen2_filesystem.bronze.name}@${azurerm_storage_account.energy.name}.dfs.core.windows.net/"

  credential_name = databricks_storage_credential.energy.name

  comment = "Bronze layer storage"
}

resource "databricks_external_location" "silver" {
  name = "el_swiss_energy_silver"

  url = "abfss://${azurerm_storage_data_lake_gen2_filesystem.silver.name}@${azurerm_storage_account.energy.name}.dfs.core.windows.net/"

  credential_name = databricks_storage_credential.energy.name

  comment = "Silver layer storage"
}

resource "databricks_external_location" "gold" {
  name = "el_swiss_energy_gold"

  url = "abfss://${azurerm_storage_data_lake_gen2_filesystem.gold.name}@${azurerm_storage_account.energy.name}.dfs.core.windows.net/"

  credential_name = databricks_storage_credential.energy.name

  comment = "Gold layer storage"
}

resource "databricks_catalog" "energy" {
  name    = "swiss_energy"
  comment = "Swiss electricity market analytics"

  storage_root = "${trimsuffix(databricks_external_location.bronze.url, "/")}/catalog"
}

resource "databricks_schema" "bronze" {
  catalog_name = databricks_catalog.energy.name
  name         = "bronze"
  comment      = "Original ingested measurement events"

  storage_root = "${trimsuffix(databricks_external_location.bronze.url, "/")}/managed"
}

resource "databricks_schema" "silver" {
  catalog_name = databricks_catalog.energy.name
  name         = "silver"
  comment      = "Validated and deduplicated measurements"

  storage_root = "${trimsuffix(databricks_external_location.silver.url, "/")}/managed"
}

resource "databricks_schema" "gold" {
  catalog_name = databricks_catalog.energy.name
  name         = "gold"
  comment      = "Aggregated analytical datasets"

  storage_root = "${trimsuffix(databricks_external_location.gold.url, "/")}/managed"
}