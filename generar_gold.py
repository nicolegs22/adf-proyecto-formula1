"""Genera los data flows y el pipeline de la capa GOLD (modelo estrella dw_formula_1).
Uso: python3 generar_gold.py   (desde la raiz del repo)"""
import json, os

def src(nombre, columnas, consulta):
    lines = ["source(output("]
    lines += [f"          {c} as {t}" + ("," if i < len(columnas) - 1 else "") for i, (c, t) in enumerate(columnas)]
    lines += ["     ),", "     allowSchemaDrift: true,", "     validateSchema: false,",
              "     isolationLevel: 'READ_UNCOMMITTED',", f"     query: '{consulta}',", f"     format: 'query') ~> {nombre}"]
    return lines

def derive(entrada, exprs, nombre):
    lines = [f"{entrada} derive("]
    lines += [f"          {c} = {e}" + ("," if i < len(exprs) - 1 else ")") for i, (c, e) in enumerate(exprs)]
    lines[-1] += f" ~> {nombre}"
    return lines

def select(entrada, cols, nombre):
    return [f"{entrada} select(mapColumn("] + [f"          {c}" + ("," if i < len(cols) - 1 else "") for i, c in enumerate(cols)] + \
           ["     ),", "     skipDuplicateMapInputs: true,", f"     skipDuplicateMapOutputs: true) ~> {nombre}"]

def lookup(izq, der, cond, nombre):
    return [f"{izq}, {der} lookup({cond},", "     multiple: false,", "     pickup: 'any',", f"     broadcast: 'auto') ~> {nombre}"]

def sink(entrada, nombre):
    return [f"{entrada} sink(allowSchemaDrift: true,", "     validateSchema: false,", "     deletable:false,",
            "     insertable:true,", "     updateable:false,", "     upsertable:false,", "     format: 'table',",
            "     skipDuplicateMapInputs: true,", "     skipDuplicateMapOutputs: true,",
            f"     errorHandlingOption: 'stopOnFirstError') ~> {nombre}"]

def guardar(nombre, fuentes, destino, transf, lines):
    df = {"name": nombre, "properties": {"folder": {"name": "gold"}, "type": "MappingDataFlow", "typeProperties": {
        "sources": [{"dataset": {"referenceName": ds, "type": "DatasetReference"}, "name": n} for n, ds in fuentes],
        "sinks": [{"dataset": {"referenceName": destino, "type": "DatasetReference"}, "name": "gold"}],
        "transformations": [{"name": t} for t in transf],
        "scriptLines": lines}}}
    json.dump(df, open(f"dataflow/{nombre}.json", "w"), indent=4)
    print("data flow:", nombre)

os.makedirs("dataflow", exist_ok=True); os.makedirs("pipeline", exist_ok=True)
SILVER_DS = "silver_races"   # dataset de silver usado para las consultas

# ---------------- DIMENSIONES ----------------
# dim_date
L = src("silver", [("full_date", "date")], "SELECT DISTINCT race_date AS full_date FROM silver.races")
L += derive("silver", [
    ("date_sk", "toInteger(toString(full_date, 'yyyyMMdd'))"),
    ("anio", "toShort(year(full_date))"),
    ("decade", "concat(toString(toInteger(floor(year(full_date) / 10)) * 10), 's')"),
    ("trimestre", "toShort(toInteger(ceil(month(full_date) / 3.0)))"),
    ("mes", "toShort(month(full_date))"),
    ("month_name", "toString(full_date, 'MMMM')"),
    ("day_of_week", "toString(full_date, 'EEEE')"),
], "calcularFecha")
L += select("calcularFecha", ["date_sk", "full_date", "{year} = anio", "decade", "{quarter} = trimestre",
                              "{month} = mes", "month_name", "day_of_week"], "select1")
L += sink("select1", "gold")
guardar("df_gold_dim_date", [("silver", SILVER_DS)], "gold_dim_date", ["calcularFecha", "select1"], L)

# dim_race
L = src("silver", [("race_id", "integer"), ("season_year", "short"), ("round_number", "short"),
                   ("race_name", "string"), ("race_date", "date")],
        "SELECT race_id, season_year, round_number, race_name, race_date FROM silver.races")
L += derive("silver", [("race_name", "trim(race_name)")], "derivedColumn1")
L += select("derivedColumn1", ["race_id", "season_year", "round_number", "race_name", "race_date"], "select1")
L += sink("select1", "gold")
guardar("df_gold_dim_race", [("silver", SILVER_DS)], "gold_dim_race", ["derivedColumn1", "select1"], L)

# dim_driver
L = src("silver", [("driver_id", "integer"), ("driver_ref", "string"), ("permanent_number", "short"),
                   ("driver_code", "string"), ("forename", "string"), ("surname", "string"),
                   ("dob", "date"), ("nationality", "string")],
        "SELECT driver_id, driver_ref, permanent_number, driver_code, forename, surname, dob, nationality FROM silver.drivers")
L += derive("silver", [("full_name", "concat(forename, ' ', surname)")], "nombreCompleto")
L += select("nombreCompleto", ["driver_id", "driver_ref", "permanent_number", "driver_code", "forename",
                               "surname", "full_name", "dob", "nationality"], "select1")
L += sink("select1", "gold")
guardar("df_gold_dim_driver", [("silver", SILVER_DS)], "gold_dim_driver", ["nombreCompleto", "select1"], L)

# dim_constructor
L = src("silver", [("constructor_id", "integer"), ("constructor_ref", "string"),
                   ("constructor_name", "string"), ("nationality", "string")],
        "SELECT constructor_id, constructor_ref, constructor_name, nationality FROM silver.constructors")
L += sink("silver", "gold")
guardar("df_gold_dim_constructor", [("silver", SILVER_DS)], "gold_dim_constructor", [], L)

# dim_circuit
L = src("silver", [("circuit_id", "integer"), ("circuit_ref", "string"), ("circuit_name", "string"),
                   ("{location}", "string"), ("country", "string"), ("latitude", "decimal(9,6)"),
                   ("longitude", "decimal(9,6)"), ("altitude_m", "integer")],
        "SELECT circuit_id, circuit_ref, circuit_name, location, country, latitude, longitude, altitude_m FROM silver.circuits")
L += sink("silver", "gold")
guardar("df_gold_dim_circuit", [("silver", SILVER_DS)], "gold_dim_circuit", [], L)

# dim_status
L = src("silver", [("status_id", "integer"), ("status_description", "string")],
        "SELECT status_id, status_description FROM silver.status")
L += derive("silver", [
    ("is_finished_flag", "status_description == 'Finished' || startsWith(status_description, '+')"),
], "terminoCarrera")
L += derive("terminoCarrera", [
    ("status_category", "case(is_finished_flag, 'Finished', "
     "regexMatch(lower(status_description), 'accident|collision|spun|crash|damage|debris|fatal|injur'), 'Accident', "
     "regexMatch(lower(status_description), 'engine|gearbox|transmission|clutch|hydraulic|electric|brake|suspension|fuel|oil|water|radiator|overheat|power|turbo|exhaust|throttle|wheel|tyre|puncture|shaft|differential|steering|battery|mechanical|technical|cooling|pneumatic|vibration|spark|ignition|injection|alternator|axle|chassis|pump|valve|piston|crank|wing|gear|drivetrain|fire|leak|pressure'), 'Mechanical', "
     "'Other')"),
], "categoriaEstado")
L += select("categoriaEstado", ["status_id", "status_description", "status_category", "is_finished_flag"], "select1")
L += sink("select1", "gold")
guardar("df_gold_dim_status", [("silver", SILVER_DS)], "gold_dim_status", ["terminoCarrera", "categoriaEstado", "select1"], L)

# ---------------- HECHOS ----------------
DIMS = {
    "dimRace": ("gold_dim_race", [("race_sk", "integer"), ("race_id", "integer")], "SELECT race_sk, race_id FROM gold.dim_race"),
    "dimDriver": ("gold_dim_driver", [("driver_sk", "integer"), ("driver_id", "integer")], "SELECT driver_sk, driver_id FROM gold.dim_driver"),
    "dimConstructor": ("gold_dim_constructor", [("constructor_sk", "integer"), ("constructor_id", "integer")], "SELECT constructor_sk, constructor_id FROM gold.dim_constructor"),
    "dimCircuit": ("gold_dim_circuit", [("circuit_sk", "integer"), ("circuit_id", "integer")], "SELECT circuit_sk, circuit_id FROM gold.dim_circuit"),
    "dimStatus": ("gold_dim_status", [("status_sk", "integer"), ("status_id", "integer"), ("is_finished_flag", "boolean")], "SELECT status_sk, status_id, is_finished_flag FROM gold.dim_status"),
}

# fact_race_results
consulta = ("SELECT r.result_id, r.race_id AS bk_race_id, r.driver_id AS bk_driver_id, r.constructor_id AS bk_constructor_id, "
            "ra.circuit_id AS bk_circuit_id, r.status_id AS bk_status_id, ra.race_date, d.dob, r.grid_position, r.final_position, "
            "r.position_order, r.points, r.laps_completed, r.race_time_ms, r.fastest_lap_ms, r.fastest_lap_speed_kph "
            "FROM silver.results r JOIN silver.races ra ON ra.race_id = r.race_id JOIN silver.drivers d ON d.driver_id = r.driver_id")
L = src("resultados", [("result_id", "integer"), ("bk_race_id", "integer"), ("bk_driver_id", "integer"),
                       ("bk_constructor_id", "integer"), ("bk_circuit_id", "integer"), ("bk_status_id", "integer"),
                       ("race_date", "date"), ("dob", "date"), ("grid_position", "short"), ("final_position", "short"),
                       ("position_order", "short"), ("points", "decimal(6,2)"), ("laps_completed", "short"),
                       ("race_time_ms", "long"), ("fastest_lap_ms", "integer"), ("fastest_lap_speed_kph", "decimal(6,3)")], consulta)
for n, (ds, cols, q) in DIMS.items():
    L += src(n, cols, q)
L += lookup("resultados", "dimRace", "bk_race_id == race_id", "lookup1")
L += lookup("lookup1", "dimDriver", "bk_driver_id == driver_id", "lookup2")
L += lookup("lookup2", "dimConstructor", "bk_constructor_id == constructor_id", "lookup3")
L += lookup("lookup3", "dimCircuit", "bk_circuit_id == circuit_id", "lookup4")
L += lookup("lookup4", "dimStatus", "bk_status_id == status_id", "lookup5")
L += [f"lookup5 filter(!isNull(race_sk) && !isNull(driver_sk) && !isNull(constructor_sk) && !isNull(circuit_sk) && !isNull(status_sk)) ~> filter1"]
L += derive("filter1", [
    ("date_sk", "toInteger(toString(race_date, 'yyyyMMdd'))"),
    ("is_win", "iif(!isNull(final_position) && final_position == 1, toShort(1), toShort(0))"),
    ("is_podium", "iif(!isNull(final_position) && final_position <= 3, toShort(1), toShort(0))"),
    ("is_dnf", "iif(is_finished_flag, toShort(0), toShort(1))"),
    ("positions_gained", "iif(grid_position > 0 && !isNull(final_position), toShort(grid_position - final_position), toShort(null()))"),
    ("driver_age_at_race", "iif(isNull(dob), toDecimal(null(), 4, 1), toDecimal(daysBetween(dob, race_date) / 365.25, 4, 1))"),
], "derivedColumn1")
L += select("derivedColumn1", ["result_id", "race_sk", "date_sk", "driver_sk", "constructor_sk", "circuit_sk", "status_sk",
                               "grid_position", "final_position", "position_order", "points", "laps_completed", "race_time_ms",
                               "fastest_lap_ms", "fastest_lap_speed_kph", "is_win", "is_podium", "is_dnf",
                               "positions_gained", "driver_age_at_race"], "select1")
L += sink("select1", "gold")
guardar("df_gold_fact_race_results", [("resultados", SILVER_DS)] + [(n, d[0]) for n, d in DIMS.items()],
        "gold_fact_race_results",
        ["lookup1", "lookup2", "lookup3", "lookup4", "lookup5", "filter1", "derivedColumn1", "select1"], L)

# fact_pit_stops
consulta = ("SELECT p.race_id AS bk_race_id, p.driver_id AS bk_driver_id, "
            "(SELECT MIN(r.constructor_id) FROM silver.results r WHERE r.race_id = p.race_id AND r.driver_id = p.driver_id) AS bk_constructor_id, "
            "ra.circuit_id AS bk_circuit_id, ra.race_date, p.stop_number, p.lap_number, p.duration_ms "
            "FROM silver.pit_stops p JOIN silver.races ra ON ra.race_id = p.race_id")
L = src("paradas", [("bk_race_id", "integer"), ("bk_driver_id", "integer"), ("bk_constructor_id", "integer"),
                    ("bk_circuit_id", "integer"), ("race_date", "date"), ("stop_number", "short"),
                    ("lap_number", "short"), ("duration_ms", "integer")], consulta)
for n in ["dimRace", "dimDriver", "dimConstructor", "dimCircuit"]:
    ds, cols, q = DIMS[n]; L += src(n, cols, q)
L += lookup("paradas", "dimRace", "bk_race_id == race_id", "lookup1")
L += lookup("lookup1", "dimDriver", "bk_driver_id == driver_id", "lookup2")
L += lookup("lookup2", "dimConstructor", "bk_constructor_id == constructor_id", "lookup3")
L += lookup("lookup3", "dimCircuit", "bk_circuit_id == circuit_id", "lookup4")
L += [f"lookup4 filter(!isNull(race_sk) && !isNull(driver_sk) && !isNull(constructor_sk) && !isNull(circuit_sk) && duration_ms > 0) ~> filter1"]
L += derive("filter1", [
    ("date_sk", "toInteger(toString(race_date, 'yyyyMMdd'))"),
    ("duration_sec", "toDecimal(duration_ms / 1000.0, 8, 3)"),
], "derivedColumn1")
L += select("derivedColumn1", ["race_sk", "date_sk", "driver_sk", "constructor_sk", "circuit_sk",
                               "stop_number", "lap_number", "duration_ms", "duration_sec"], "select1")
L += sink("select1", "gold")
guardar("df_gold_fact_pit_stops", [("paradas", SILVER_DS)] + [(n, DIMS[n][0]) for n in ["dimRace", "dimDriver", "dimConstructor", "dimCircuit"]],
        "gold_fact_pit_stops", ["lookup1", "lookup2", "lookup3", "lookup4", "filter1", "derivedColumn1", "select1"], L)

# ---------------- PIPELINE ----------------
limpiar = ("delete from gold.fact_pit_stops;\ndelete from gold.fact_race_results;\n"
           "delete from gold.dim_date;\ndelete from gold.dim_race;\ndelete from gold.dim_driver;\n"
           "delete from gold.dim_constructor;\ndelete from gold.dim_circuit;\ndelete from gold.dim_status;")
acts = [{"name": "Script_limpiar_gold", "type": "Script", "dependsOn": [],
         "policy": {"timeout": "0.12:00:00", "retry": 0, "retryIntervalInSeconds": 30, "secureOutput": False, "secureInput": False},
         "userProperties": [],
         "linkedServiceName": {"referenceName": "ls_sql_dw", "type": "LinkedServiceReference"},
         "typeProperties": {"scripts": [{"type": "NonQuery", "text": limpiar}], "scriptBlockExecutionTimeout": "02:00:00"}}]
orden = ["dim_date", "dim_race", "dim_driver", "dim_constructor", "dim_circuit", "dim_status", "fact_race_results", "fact_pit_stops"]
previo = "Script_limpiar_gold"
for t in orden:
    acts.append({"name": f"Flujo_gold_{t}", "type": "ExecuteDataFlow",
                 "dependsOn": [{"activity": previo, "dependencyConditions": ["Succeeded"]}],
                 "policy": {"timeout": "0.12:00:00", "retry": 0, "retryIntervalInSeconds": 30, "secureOutput": False, "secureInput": False},
                 "userProperties": [],
                 "typeProperties": {"dataflow": {"referenceName": f"df_gold_{t}", "type": "DataFlowReference"},
                                    "compute": {"coreCount": 8, "computeType": "General"}, "traceLevel": "Fine"}})
    previo = f"Flujo_gold_{t}"
json.dump({"name": "pl_gold", "properties": {"activities": acts, "folder": {"name": "gold"}, "annotations": []}},
          open("pipeline/pl_gold.json", "w"), indent=4)
print("pipeline: pl_gold")
