# =====================================================================
# DATA FACTORY: RAW (blob) -> BRONZE (Azure SQL)  y  BRONZE -> SILVER
# Solo se cargan los 7 CSV que necesita el modelo gold (parte 1)
# =====================================================================
locals {
  bronze_files = toset([
    "circuits",
    "constructors",
    "drivers",
    "races",
    "results",
    "pit_stops",
    "status",
  ])
}

# Dataset de origen: un CSV por archivo en raw/formula1/
resource "azurerm_data_factory_dataset_delimited_text" "csv" {
  for_each            = local.bronze_files
  name                = "ds_raw_${each.key}"
  data_factory_id     = azurerm_data_factory.adf.id
  linked_service_name = azurerm_data_factory_linked_service_azure_blob_storage.ls_raw.name

  azure_blob_storage_location {
    container = azurerm_storage_container.raw.name
    path      = "formula1"
    filename  = "${each.key}.csv"
  }

  column_delimiter    = ","
  quote_character     = "\""
  escape_character    = "\"" # IMPORTANTE: si fuera "\" se perderian los \N del dataset
  encoding            = "UTF-8"
  first_row_as_header = true
}

# Dataset de destino: tabla bronze.<archivo>
resource "azurerm_data_factory_dataset_azure_sql_table" "bronze" {
  for_each          = local.bronze_files
  name              = "ds_bronze_${each.key}"
  data_factory_id   = azurerm_data_factory.adf.id
  linked_service_id = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.id
  schema            = "bronze"
  table             = each.key
}

# Pipeline 1: copia los 7 CSV en paralelo a bronze (trunca antes de cargar)
resource "azurerm_data_factory_pipeline" "raw_to_bronze" {
  name            = "pl_raw_to_bronze"
  data_factory_id = azurerm_data_factory.adf.id
  description     = "Copia los CSV necesarios desde el contenedor raw a las tablas bronze"

  activities_json = jsonencode([
    for f in sort(tolist(local.bronze_files)) : {
      name = "copy_${f}"
      type = "Copy"
      inputs = [{
        referenceName = azurerm_data_factory_dataset_delimited_text.csv[f].name
        type          = "DatasetReference"
      }]
      outputs = [{
        referenceName = azurerm_data_factory_dataset_azure_sql_table.bronze[f].name
        type          = "DatasetReference"
      }]
      typeProperties = {
        source = {
          type           = "DelimitedTextSource"
          storeSettings  = { type = "AzureBlobStorageReadSettings", recursive = false }
          formatSettings = { type = "DelimitedTextReadSettings" }
        }
        sink = {
          type          = "AzureSqlSink"
          preCopyScript = "TRUNCATE TABLE bronze.${f}"
          writeBehavior = "insert"
        }
        enableStaging = false
      }
    }
  ])
}

# Pipeline 2: limpia bronze -> silver con el procedimiento silver.sp_load_silver
resource "azurerm_data_factory_pipeline" "bronze_to_silver" {
  name            = "pl_bronze_to_silver"
  data_factory_id = azurerm_data_factory.adf.id
  description     = "Limpieza y tipado de datos de bronze a silver (con cuarentena)"

  activities_json = jsonencode([
    {
      name = "sp_load_silver"
      type = "SqlServerStoredProcedure"
      linkedServiceName = {
        referenceName = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.name
        type          = "LinkedServiceReference"
      }
      typeProperties = {
        storedProcedureName = "[silver].[sp_load_silver]"
      }
    }
  ])
}
