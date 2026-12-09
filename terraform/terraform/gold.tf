# =====================================================================
# SILVER -> GOLD con Mapping Data Flows + exportacion de GOLD a CSV
# =====================================================================
locals {
  gold_tables = toset([
    "dim_date", "dim_race", "dim_driver", "dim_constructor",
    "dim_circuit", "dim_status", "fact_race_results", "fact_pit_stops",
  ])
  sink_opts = "deletable: false, insertable: true, updateable: false, upsertable: false, format: 'table', skipDuplicateMapInputs: true, skipDuplicateMapOutputs: true, errorHandlingOption: 'stopOnFirstError'"
  src_opts  = "allowSchemaDrift: true, validateSchema: false, isolationLevel: 'READ_UNCOMMITTED'"
}

# Runtime de Data Flows con TTL: los flujos en secuencia reutilizan el cluster
resource "azurerm_data_factory_integration_runtime_azure" "dataflows" {
  name              = "ir-dataflows"
  data_factory_id   = azurerm_data_factory.adf.id
  location          = "AutoResolve"
  compute_type      = "General"
  core_count        = 8
  time_to_live_min  = 10
}

# Dataset generico para leer silver por consulta
resource "azurerm_data_factory_dataset_azure_sql_table" "silver_query" {
  name              = "ds_silver_query"
  data_factory_id   = azurerm_data_factory.adf.id
  linked_service_id = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.id
  schema            = "silver"
  table             = "races"
}

# Un dataset por tabla gold (sink de los data flows y origen de la exportacion)
resource "azurerm_data_factory_dataset_azure_sql_table" "gold" {
  for_each          = local.gold_tables
  name              = "ds_gold_${each.key}"
  data_factory_id   = azurerm_data_factory.adf.id
  linked_service_id = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.id
  schema            = "gold"
  table             = each.key
}

# ------------------------------ DIMENSIONES ------------------------------
resource "azurerm_data_factory_data_flow" "dim_date" {
  name            = "df_gold_dim_date"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  description     = "Calendario a partir de las fechas de carrera"
  source {
    name = "srcRaceDates"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimDate"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_date"].name }
  }
  script = <<EOT
source(output(
		full_date as date
	),
	${local.src_opts},
	query: 'SELECT full_date FROM silver.vw_race_dates',
	format: 'query') ~> srcRaceDates
srcRaceDates filter(!isNull(full_date)) ~> fltFechaValida
fltFechaValida derive(date_sk = toInteger(toString(full_date, 'yyyyMMdd')),
		cal_year = toShort(year(full_date)),
		decade = concat(toString(toInteger(floor(year(full_date) / 10)) * 10), 's'),
		cal_quarter = toShort(toInteger(ceil(month(full_date) / 3.0))),
		cal_month = toShort(month(full_date)),
		month_name = toString(full_date, 'MMMM'),
		day_of_week = toString(full_date, 'EEEE')) ~> drvCalendario
drvCalendario sink(${local.sink_opts},
	mapColumn(
		date_sk,
		full_date,
		year = cal_year,
		decade,
		quarter = cal_quarter,
		month = cal_month,
		month_name,
		day_of_week
	)) ~> sinkDimDate
EOT
}

resource "azurerm_data_factory_data_flow" "dim_race" {
  name            = "df_gold_dim_race"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  source {
    name = "srcRaces"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimRace"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_race"].name }
  }
  script = <<EOT
source(output(
		race_id as integer,
		season_year as short,
		round_number as short,
		race_name as string,
		race_date as date
	),
	${local.src_opts},
	query: 'SELECT race_id, season_year, round_number, race_name, race_date FROM silver.races',
	format: 'query') ~> srcRaces
srcRaces derive(race_name = trim(race_name)) ~> drvLimpieza
drvLimpieza sink(${local.sink_opts},
	mapColumn(
		race_id,
		season_year,
		round_number,
		race_name,
		race_date
	)) ~> sinkDimRace
EOT
}

resource "azurerm_data_factory_data_flow" "dim_driver" {
  name            = "df_gold_dim_driver"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  source {
    name = "srcDrivers"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimDriver"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_driver"].name }
  }
  script = <<EOT
source(output(
		driver_id as integer,
		driver_ref as string,
		permanent_number as short,
		driver_code as string,
		forename as string,
		surname as string,
		dob as date,
		nationality as string
	),
	${local.src_opts},
	query: 'SELECT driver_id, driver_ref, permanent_number, driver_code, forename, surname, dob, nationality FROM silver.drivers',
	format: 'query') ~> srcDrivers
srcDrivers derive(driver_ref = lower(trim(driver_ref)),
		driver_code = upper(trim(driver_code)),
		forename = trim(forename),
		surname = trim(surname),
		full_name = concat(trim(forename), ' ', trim(surname)),
		nationality = iif(isNull(nationality) || trim(nationality) == '', 'Unknown', trim(nationality))) ~> drvNombreCompleto
drvNombreCompleto sink(${local.sink_opts},
	mapColumn(
		driver_id,
		driver_ref,
		permanent_number,
		driver_code,
		forename,
		surname,
		full_name,
		dob,
		nationality
	)) ~> sinkDimDriver
EOT
}

resource "azurerm_data_factory_data_flow" "dim_constructor" {
  name            = "df_gold_dim_constructor"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  source {
    name = "srcConstructors"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimConstructor"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_constructor"].name }
  }
  script = <<EOT
source(output(
		constructor_id as integer,
		constructor_ref as string,
		constructor_name as string,
		nationality as string
	),
	${local.src_opts},
	query: 'SELECT constructor_id, constructor_ref, constructor_name, nationality FROM silver.constructors',
	format: 'query') ~> srcConstructors
srcConstructors derive(constructor_ref = lower(trim(constructor_ref)),
		constructor_name = trim(constructor_name),
		nationality = iif(isNull(nationality) || trim(nationality) == '', 'Unknown', trim(nationality))) ~> drvLimpieza
drvLimpieza sink(${local.sink_opts},
	mapColumn(
		constructor_id,
		constructor_ref,
		constructor_name,
		nationality
	)) ~> sinkDimConstructor
EOT
}

resource "azurerm_data_factory_data_flow" "dim_circuit" {
  name            = "df_gold_dim_circuit"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  source {
    name = "srcCircuits"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimCircuit"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_circuit"].name }
  }
  script = <<EOT
source(output(
		circuit_id as integer,
		circuit_ref as string,
		circuit_name as string,
		circuit_location as string,
		country as string,
		latitude as decimal(9,6),
		longitude as decimal(9,6),
		altitude_m as integer
	),
	${local.src_opts},
	query: 'SELECT circuit_id, circuit_ref, circuit_name, [location] AS circuit_location, country, latitude, longitude, altitude_m FROM silver.circuits',
	format: 'query') ~> srcCircuits
srcCircuits derive(circuit_ref = lower(trim(circuit_ref)),
		circuit_name = trim(circuit_name),
		circuit_location = trim(circuit_location),
		country = trim(country)) ~> drvLimpieza
drvLimpieza sink(${local.sink_opts},
	mapColumn(
		circuit_id,
		circuit_ref,
		circuit_name,
		location = circuit_location,
		country,
		latitude,
		longitude,
		altitude_m
	)) ~> sinkDimCircuit
EOT
}

resource "azurerm_data_factory_data_flow" "dim_status" {
  name            = "df_gold_dim_status"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  description     = "Clasifica cada estado en Finished / Accident / Mechanical / Other"
  source {
    name = "srcStatus"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  sink {
    name = "sinkDimStatus"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_status"].name }
  }
  script = <<EOT
source(output(
		status_id as integer,
		status_description as string
	),
	${local.src_opts},
	query: 'SELECT status_id, status_description FROM silver.status',
	format: 'query') ~> srcStatus
srcStatus derive(status_description = trim(status_description),
		is_finished_flag = trim(status_description) == 'Finished' || startsWith(trim(status_description), '+')) ~> drvTerminado
drvTerminado derive(status_category = case(
			is_finished_flag, 'Finished',
			regexMatch(lower(status_description), 'accident|collision|spun|crash|damage|debris|fatal|injur'), 'Accident',
			regexMatch(lower(status_description), 'engine|gearbox|transmission|clutch|hydraulic|electric|brake|suspension|fuel|oil|water|radiator|overheat|power|turbo|exhaust|throttle|wheel|tyre|puncture|shaft|differential|steering|battery|ers|mechanical|technical|cooling|pneumatic|vibration|spark|ignition|injection|alternator|axle|chassis|distributor|magneto|pump|valve|piston|crank|undertray|wing|gear|drivetrain|joint|fire|leak|pressure'), 'Mechanical',
			'Other')) ~> drvCategoria
drvCategoria sink(${local.sink_opts},
	mapColumn(
		status_id,
		status_description,
		status_category,
		is_finished_flag
	)) ~> sinkDimStatus
EOT
}

# -------------------------------- HECHOS --------------------------------
resource "azurerm_data_factory_data_flow" "fact_race_results" {
  name            = "df_gold_fact_race_results"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  description     = "Resultados por piloto y carrera con lookups a las 6 dimensiones"
  source {
    name = "srcResults"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  source {
    name = "dimRace"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_race"].name }
  }
  source {
    name = "dimDriver"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_driver"].name }
  }
  source {
    name = "dimConstructor"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_constructor"].name }
  }
  source {
    name = "dimCircuit"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_circuit"].name }
  }
  source {
    name = "dimStatus"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_status"].name }
  }
  sink {
    name = "sinkFactResults"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["fact_race_results"].name }
  }
  script = <<EOT
source(output(
		result_id as integer,
		bk_race_id as integer,
		bk_driver_id as integer,
		bk_constructor_id as integer,
		bk_circuit_id as integer,
		bk_status_id as integer,
		race_date as date,
		dob as date,
		grid_position as short,
		final_position as short,
		position_order as short,
		points as decimal(6,2),
		laps_completed as short,
		race_time_ms as long,
		fastest_lap_ms as integer,
		fastest_lap_speed_kph as decimal(6,3)
	),
	${local.src_opts},
	query: 'SELECT * FROM silver.vw_fact_race_results_src',
	format: 'query') ~> srcResults
source(output(
		race_sk as integer,
		race_id as integer
	),
	${local.src_opts},
	query: 'SELECT race_sk, race_id FROM gold.dim_race',
	format: 'query') ~> dimRace
source(output(
		driver_sk as integer,
		driver_id as integer
	),
	${local.src_opts},
	query: 'SELECT driver_sk, driver_id FROM gold.dim_driver',
	format: 'query') ~> dimDriver
source(output(
		constructor_sk as integer,
		constructor_id as integer
	),
	${local.src_opts},
	query: 'SELECT constructor_sk, constructor_id FROM gold.dim_constructor',
	format: 'query') ~> dimConstructor
source(output(
		circuit_sk as integer,
		circuit_id as integer
	),
	${local.src_opts},
	query: 'SELECT circuit_sk, circuit_id FROM gold.dim_circuit',
	format: 'query') ~> dimCircuit
source(output(
		status_sk as integer,
		status_id as integer,
		is_finished_flag as boolean
	),
	${local.src_opts},
	query: 'SELECT status_sk, status_id, is_finished_flag FROM gold.dim_status',
	format: 'query') ~> dimStatus
srcResults, dimRace lookup(bk_race_id == race_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkRace
lkRace, dimDriver lookup(bk_driver_id == driver_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkDriver
lkDriver, dimConstructor lookup(bk_constructor_id == constructor_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkConstructor
lkConstructor, dimCircuit lookup(bk_circuit_id == circuit_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkCircuit
lkCircuit, dimStatus lookup(bk_status_id == status_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkStatus
lkStatus filter(!isNull(race_sk) && !isNull(driver_sk) && !isNull(constructor_sk) && !isNull(circuit_sk) && !isNull(status_sk)) ~> fltClavesValidas
fltClavesValidas derive(date_sk = toInteger(toString(race_date, 'yyyyMMdd')),
		is_win = iif(!isNull(final_position) && final_position == 1, toShort(1), toShort(0)),
		is_podium = iif(!isNull(final_position) && final_position <= 3, toShort(1), toShort(0)),
		is_dnf = iif(is_finished_flag, toShort(0), toShort(1)),
		positions_gained = iif(grid_position > 0 && !isNull(final_position), toShort(grid_position - final_position), toShort(null())),
		driver_age_at_race = iif(isNull(dob), toDecimal(null(), 4, 1), toDecimal(daysBetween(dob, race_date) / 365.25, 4, 1))) ~> drvMetricas
drvMetricas sink(${local.sink_opts},
	mapColumn(
		result_id,
		race_sk,
		date_sk,
		driver_sk,
		constructor_sk,
		circuit_sk,
		status_sk,
		grid_position,
		final_position,
		position_order,
		points,
		laps_completed,
		race_time_ms,
		fastest_lap_ms,
		fastest_lap_speed_kph,
		is_win,
		is_podium,
		is_dnf,
		positions_gained,
		driver_age_at_race
	)) ~> sinkFactResults
EOT
}

resource "azurerm_data_factory_data_flow" "fact_pit_stops" {
  name            = "df_gold_fact_pit_stops"
  data_factory_id = azurerm_data_factory.adf.id
  folder          = "gold"
  description     = "Paradas en boxes con lookups a carrera, piloto, escuderia y circuito"
  source {
    name = "srcPitStops"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.silver_query.name }
  }
  source {
    name = "dimRace"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_race"].name }
  }
  source {
    name = "dimDriver"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_driver"].name }
  }
  source {
    name = "dimConstructor"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_constructor"].name }
  }
  source {
    name = "dimCircuit"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["dim_circuit"].name }
  }
  sink {
    name = "sinkFactPitStops"
    dataset { name = azurerm_data_factory_dataset_azure_sql_table.gold["fact_pit_stops"].name }
  }
  script = <<EOT
source(output(
		bk_race_id as integer,
		bk_driver_id as integer,
		bk_constructor_id as integer,
		bk_circuit_id as integer,
		race_date as date,
		stop_number as short,
		lap_number as short,
		duration_ms as integer
	),
	${local.src_opts},
	query: 'SELECT * FROM silver.vw_fact_pit_stops_src',
	format: 'query') ~> srcPitStops
source(output(
		race_sk as integer,
		race_id as integer
	),
	${local.src_opts},
	query: 'SELECT race_sk, race_id FROM gold.dim_race',
	format: 'query') ~> dimRace
source(output(
		driver_sk as integer,
		driver_id as integer
	),
	${local.src_opts},
	query: 'SELECT driver_sk, driver_id FROM gold.dim_driver',
	format: 'query') ~> dimDriver
source(output(
		constructor_sk as integer,
		constructor_id as integer
	),
	${local.src_opts},
	query: 'SELECT constructor_sk, constructor_id FROM gold.dim_constructor',
	format: 'query') ~> dimConstructor
source(output(
		circuit_sk as integer,
		circuit_id as integer
	),
	${local.src_opts},
	query: 'SELECT circuit_sk, circuit_id FROM gold.dim_circuit',
	format: 'query') ~> dimCircuit
srcPitStops, dimRace lookup(bk_race_id == race_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkRace
lkRace, dimDriver lookup(bk_driver_id == driver_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkDriver
lkDriver, dimConstructor lookup(bk_constructor_id == constructor_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkConstructor
lkConstructor, dimCircuit lookup(bk_circuit_id == circuit_id,
	multiple: false,
	pickup: 'any',
	broadcast: 'auto') ~> lkCircuit
lkCircuit filter(!isNull(race_sk) && !isNull(driver_sk) && !isNull(constructor_sk) && !isNull(circuit_sk) && duration_ms > 0) ~> fltClavesValidas
fltClavesValidas derive(date_sk = toInteger(toString(race_date, 'yyyyMMdd')),
		duration_sec = toDecimal(duration_ms / 1000.0, 8, 3)) ~> drvSegundos
drvSegundos sink(${local.sink_opts},
	mapColumn(
		race_sk,
		date_sk,
		driver_sk,
		constructor_sk,
		circuit_sk,
		stop_number,
		lap_number,
		duration_ms,
		duration_sec
	)) ~> sinkFactPitStops
EOT
}

# ------------------------- PIPELINE SILVER -> GOLD -------------------------
locals {
  df_ir = {
    referenceName = azurerm_data_factory_integration_runtime_azure.dataflows.name
    type          = "IntegrationRuntimeReference"
  }
  # orden de ejecucion: [actividad, data flow, depende de]
  gold_steps = [
    ["df_dim_date", azurerm_data_factory_data_flow.dim_date.name, "sp_reset_gold"],
    ["df_dim_race", azurerm_data_factory_data_flow.dim_race.name, "df_dim_date"],
    ["df_dim_driver", azurerm_data_factory_data_flow.dim_driver.name, "df_dim_race"],
    ["df_dim_constructor", azurerm_data_factory_data_flow.dim_constructor.name, "df_dim_driver"],
    ["df_dim_circuit", azurerm_data_factory_data_flow.dim_circuit.name, "df_dim_constructor"],
    ["df_dim_status", azurerm_data_factory_data_flow.dim_status.name, "df_dim_circuit"],
    ["df_fact_race_results", azurerm_data_factory_data_flow.fact_race_results.name, "df_dim_status"],
    ["df_fact_pit_stops", azurerm_data_factory_data_flow.fact_pit_stops.name, "df_fact_race_results"],
  ]
}

resource "azurerm_data_factory_pipeline" "silver_to_gold" {
  name            = "pl_silver_to_gold"
  data_factory_id = azurerm_data_factory.adf.id
  description     = "Limpia gold, carga 6 dimensiones y luego 2 hechos con Data Flows"

  activities_json = jsonencode(concat(
    [{
      name = "sp_reset_gold"
      type = "SqlServerStoredProcedure"
      linkedServiceName = {
        referenceName = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.name
        type          = "LinkedServiceReference"
      }
      typeProperties = { storedProcedureName = "[gold].[sp_reset_gold]" }
    }],
    [for s in local.gold_steps : {
      name      = s[0]
      type      = "ExecuteDataFlow"
      dependsOn = [{ activity = s[2], dependencyConditions = ["Succeeded"] }]
      typeProperties = {
        dataflow           = { referenceName = s[1], type = "DataFlowReference" }
        integrationRuntime = local.df_ir
        traceLevel         = "Fine"
      }
    }],
    [{
      name      = "sp_post_load"
      type      = "SqlServerStoredProcedure"
      dependsOn = [{ activity = "df_fact_pit_stops", dependencyConditions = ["Succeeded"] }]
      linkedServiceName = {
        referenceName = azurerm_data_factory_linked_service_azure_sql_database.ls_sql.name
        type          = "LinkedServiceReference"
      }
      typeProperties = { storedProcedureName = "[gold].[sp_post_load]" }
    }]
  ))
}

# ------------------------- EXPORTAR GOLD A CSV -------------------------
resource "azurerm_storage_container" "gold" {
  name                  = "gold"
  storage_account_id    = azurerm_storage_account.raw.id
  container_access_type = "private"
}

resource "azurerm_data_factory_dataset_delimited_text" "gold_csv" {
  for_each            = local.gold_tables
  name                = "ds_csv_${each.key}"
  data_factory_id     = azurerm_data_factory.adf.id
  linked_service_name = azurerm_data_factory_linked_service_azure_blob_storage.ls_raw.name

  azure_blob_storage_location {
    container = azurerm_storage_container.gold.name
    path      = "export"
    filename  = "${each.key}.csv"
  }

  column_delimiter    = ","
  quote_character     = "\""
  escape_character    = "\""
  encoding            = "UTF-8"
  first_row_as_header = true
}

resource "azurerm_data_factory_pipeline" "gold_to_csv" {
  name            = "pl_gold_to_csv"
  data_factory_id = azurerm_data_factory.adf.id
  description     = "Exporta las 8 tablas gold a CSV (contenedor gold/export) para Tableau"

  activities_json = jsonencode([
    for t in sort(tolist(local.gold_tables)) : {
      name    = "export_${t}"
      type    = "Copy"
      inputs  = [{ referenceName = azurerm_data_factory_dataset_azure_sql_table.gold[t].name, type = "DatasetReference" }]
      outputs = [{ referenceName = azurerm_data_factory_dataset_delimited_text.gold_csv[t].name, type = "DatasetReference" }]
      typeProperties = {
        source = { type = "AzureSqlSource" }
        sink = {
          type           = "DelimitedTextSink"
          storeSettings  = { type = "AzureBlobStorageWriteSettings" }
          formatSettings = { type = "DelimitedTextWriteSettings", quoteAllText = true, fileExtension = ".csv" }
        }
        enableStaging = false
      }
    }
  ])
}

# ------------------------- PIPELINE MAESTRO -------------------------
resource "azurerm_data_factory_pipeline" "master" {
  name            = "pl_master_formula1"
  data_factory_id = azurerm_data_factory.adf.id
  description     = "Orquesta RAW -> BRONZE -> SILVER -> GOLD -> CSV"

  activities_json = jsonencode([
    {
      name           = "run_raw_to_bronze"
      type           = "ExecutePipeline"
      typeProperties = { pipeline = { referenceName = azurerm_data_factory_pipeline.raw_to_bronze.name, type = "PipelineReference" }, waitOnCompletion = true }
    },
    {
      name           = "run_bronze_to_silver"
      type           = "ExecutePipeline"
      dependsOn      = [{ activity = "run_raw_to_bronze", dependencyConditions = ["Succeeded"] }]
      typeProperties = { pipeline = { referenceName = azurerm_data_factory_pipeline.bronze_to_silver.name, type = "PipelineReference" }, waitOnCompletion = true }
    },
    {
      name           = "run_silver_to_gold"
      type           = "ExecutePipeline"
      dependsOn      = [{ activity = "run_bronze_to_silver", dependencyConditions = ["Succeeded"] }]
      typeProperties = { pipeline = { referenceName = azurerm_data_factory_pipeline.silver_to_gold.name, type = "PipelineReference" }, waitOnCompletion = true }
    },
    {
      name           = "run_gold_to_csv"
      type           = "ExecutePipeline"
      dependsOn      = [{ activity = "run_silver_to_gold", dependencyConditions = ["Succeeded"] }]
      typeProperties = { pipeline = { referenceName = azurerm_data_factory_pipeline.gold_to_csv.name, type = "PipelineReference" }, waitOnCompletion = true }
    },
  ])
}
