output "resource_group" {
  value = azurerm_resource_group.rg.name
}

output "storage_account" {
  value = azurerm_storage_account.raw.name
}

output "csv_subidos" {
  value = sort([for b in azurerm_storage_blob.csv : b.name])
}

output "sql_server_fqdn" {
  value = azurerm_mssql_server.sql.fully_qualified_domain_name
}

output "sql_database" {
  value = azurerm_mssql_database.dw.name
}

output "data_factory" {
  value = azurerm_data_factory.adf.name
}
