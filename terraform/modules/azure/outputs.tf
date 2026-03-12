output "adf_name" {
  value = azurerm_data_factory.main.name
}

output "adf_id" {
  value = azurerm_data_factory.main.id
}

output "resource_group_name" {
  value = azurerm_resource_group.main.name
}

output "storage_account_name" {
  value = azurerm_storage_account.staging.name
}

output "storage_account_connection_string" {
  value     = azurerm_storage_account.staging.primary_connection_string
  sensitive = true
}

output "claims_container_name" {
  value = azurerm_storage_container.claims.name
}

output "service_orders_container_name" {
  value = azurerm_storage_container.service_orders.name
}

output "function_app_url" {
  value = "https://${azurerm_linux_function_app.blob_to_s3.default_hostname}"
}

output "function_app_name" {
  value = azurerm_linux_function_app.blob_to_s3.name
}
