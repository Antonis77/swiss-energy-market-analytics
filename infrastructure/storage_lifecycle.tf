resource "azurerm_storage_management_policy" "energy" {
  storage_account_id = azurerm_storage_account.energy.id

  rule {
    name    = "delete-old-meteo-grib"
    enabled = true

    filters {
      prefix_match = ["bronze/meteo/"]
      blob_types   = ["blockBlob"]
    }

    actions {
      base_blob {
        delete_after_days_since_modification_greater_than = 30
      }
    }
  }
}