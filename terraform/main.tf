# ---------- Sufijo unico para nombres globales ----------
resource "random_string" "suffix" {
  length  = 5
  upper   = false
  special = false
}

locals {
  suffix = random_string.suffix.result
  tags = {
    proyecto = "dw_formula_1"
    curso    = "data-engineering"
  }
}

# ---------- Resource Group ----------
resource "azurerm_resource_group" "rg" {
  name     = "rg-${var.project}-dw"
  location = var.location
  tags     = local.tags
}

# ---------- RAW: Storage Account + contenedor ----------
resource "azurerm_storage_account" "raw" {
  name                     = "st${var.project}raw${local.suffix}"
  resource_group_name      = azurerm_resource_group.rg.name
  location                 = azurerm_resource_group.rg.location
  account_tier             = "Standard"
  account_replication_type = "LRS"
  min_tls_version          = "TLS1_2"
  tags                     = local.tags
}

resource "azurerm_storage_container" "raw" {
  name                  = "raw"
  storage_account_id    = azurerm_storage_account.raw.id
  container_access_type = "private"
}

# Sube todos los CSV de la carpeta data/ al contenedor raw
resource "azurerm_storage_blob" "csv" {
  for_each               = fileset(var.data_dir, "*.csv")
  name                   = "formula1/${each.value}"
  storage_account_name   = azurerm_storage_account.raw.name
  storage_container_name = azurerm_storage_container.raw.name
  type                   = "Block"
  source                 = "${var.data_dir}/${each.value}"
  content_md5            = filemd5("${var.data_dir}/${each.value}")
}

# ---------- Azure SQL (Bronze / Silver / Gold como esquemas) ----------
resource "azurerm_mssql_server" "sql" {
  name                          = "sql-${var.project}-${var.sql_location}-${local.suffix}"
  resource_group_name           = azurerm_resource_group.rg.name
  location                      = var.sql_location
  version                       = "12.0"
  administrator_login           = var.sql_admin_user
  administrator_login_password  = var.sql_admin_password
  minimum_tls_version           = "1.2"
  public_network_access_enabled = true
  tags                          = local.tags
}

resource "azurerm_mssql_database" "dw" {
  name         = "dw_formula_1"
  server_id    = azurerm_mssql_server.sql.id
  sku_name     = var.sql_sku
  storage_account_type = "Local"
  max_size_gb  = 2
  collation    = "SQL_Latin1_General_CP1_CI_AS"
  tags         = local.tags
}

# Permite que Data Factory (servicios de Azure) se conecte
resource "azurerm_mssql_firewall_rule" "azure_services" {
  name             = "AllowAzureServices"
  server_id        = azurerm_mssql_server.sql.id
  start_ip_address = "0.0.0.0"
  end_ip_address   = "0.0.0.0"
}

# Permite tu IP publica actual (VS Code / Azure Data Studio)
data "http" "my_ip" {
  url = "https://api.ipify.org"
}

resource "azurerm_mssql_firewall_rule" "my_ip" {
  name             = "MiIP"
  server_id        = azurerm_mssql_server.sql.id
  start_ip_address = chomp(data.http.my_ip.response_body)
  end_ip_address   = chomp(data.http.my_ip.response_body)
}

# ---------- Azure Data Factory ----------
resource "azurerm_data_factory" "adf" {
  name                = "adf-${var.project}-${local.suffix}"
  resource_group_name = azurerm_resource_group.rg.name
  location            = azurerm_resource_group.rg.location
  tags                = local.tags

  identity {
    type = "SystemAssigned"
  }
}

# Linked service hacia el Storage (RAW)
resource "azurerm_data_factory_linked_service_azure_blob_storage" "ls_raw" {
  name              = "ls_raw_blob"
  data_factory_id   = azurerm_data_factory.adf.id
  connection_string = azurerm_storage_account.raw.primary_connection_string
}

# Linked service hacia Azure SQL (Bronze/Silver/Gold)
resource "azurerm_data_factory_linked_service_azure_sql_database" "ls_sql" {
  name              = "ls_sql_dw"
  data_factory_id   = azurerm_data_factory.adf.id
  connection_string = "Server=tcp:${azurerm_mssql_server.sql.fully_qualified_domain_name},1433;Database=${azurerm_mssql_database.dw.name};User ID=${var.sql_admin_user};Password=${var.sql_admin_password};Encrypt=true;TrustServerCertificate=false;Connection Timeout=30;"
}
