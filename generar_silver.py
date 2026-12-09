"""Genera datasets, data flows y pipeline de la capa SILVER para ADF (repo Git).
Uso: python3 generar_silver.py   (desde la raiz del repo)"""
import json, os

N = "'\\\\N'"  # literal DFS '\\N'  (el nulo del dataset Ergast)

def limpio(c):
    """texto limpio: '\\N' o vacio -> null, con trim"""
    return f"iif(trim({{{c}}}) == {N} || trim({{{c}}}) == '', toString(null()), trim({{{c}}}))"

def ent(c):   return f"toInteger({limpio(c)})"
def corto(c): return f"toShort({limpio(c)})"
def fecha(c): return f"toDate({limpio(c)}, 'yyyy-MM-dd')"
def dec(c, p, s): return f"toDecimal({limpio(c)}, {p}, {s})"
def def_unknown(c, n): return f"left(coalesce({limpio(c)}, 'Unknown'), {n})"
def a_ms(c):
    v = limpio(c)
    return (f"iif(instr(coalesce({v}, ''), ':') > 0, "
            f"toInteger(round(toInteger(split({v}, ':')[1]) * 60000 + toDouble(split({v}, ':')[2]) * 1000)), "
            f"toInteger(round(toDouble({v}) * 1000)))")

# tabla: (columnas bronze, [(col_silver, expresion)], claves, filtro)
T = {
 "circuits": ("circuitId,circuitRef,name,location,country,lat,lng,alt,url", [
    ("circuit_id", ent("circuitId")),
    ("circuit_ref", f"lower({limpio('circuitRef')})"),
    ("circuit_name", limpio("name")),
    ("location", def_unknown("location", 80)),
    ("country", def_unknown("country", 60)),
    ("latitude", dec("lat", 9, 6)),
    ("longitude", dec("lng", 9, 6)),
    ("altitude_m", ent("alt")),
  ], ["circuit_id"], "!isNull(circuit_id) && !isNull(circuit_name)"),
 "constructors": ("constructorId,constructorRef,name,nationality,url", [
    ("constructor_id", ent("constructorId")),
    ("constructor_ref", f"lower({limpio('constructorRef')})"),
    ("constructor_name", limpio("name")),
    ("nationality", def_unknown("nationality", 60)),
  ], ["constructor_id"], "!isNull(constructor_id) && !isNull(constructor_name)"),
 "drivers": ("driverId,driverRef,number,code,forename,surname,dob,nationality,url", [
    ("driver_id", ent("driverId")),
    ("driver_ref", f"lower({limpio('driverRef')})"),
    ("permanent_number", corto("number")),
    ("driver_code", f"iif(length(coalesce({limpio('code')}, '')) == 3, upper({limpio('code')}), toString(null()))"),
    ("forename", limpio("forename")),
    ("surname", limpio("surname")),
    ("dob", fecha("dob")),
    ("nationality", def_unknown("nationality", 60)),
  ], ["driver_id"], "!isNull(driver_id) && !isNull(forename) && !isNull(surname)"),
 "races": ("raceId,year,round,circuitId,name,date,time,url,fp1_date,fp1_time,fp2_date,fp2_time,fp3_date,fp3_time,quali_date,quali_time,sprint_date,sprint_time", [
    ("race_id", ent("raceId")),
    ("season_year", corto("year")),
    ("round_number", corto("round")),
    ("circuit_id", ent("circuitId")),
    ("race_name", limpio("name")),
    ("race_date", fecha("date")),
  ], ["race_id"], "!isNull(race_id) && !isNull(race_date) && !isNull(circuit_id) && season_year >= 1950"),
 "status": ("statusId,status", [
    ("status_id", ent("statusId")),
    ("status_description", limpio("status")),
  ], ["status_id"], "!isNull(status_id) && !isNull(status_description)"),
 "pit_stops": ("raceId,driverId,stop,lap,time,duration,milliseconds", [
    ("race_id", ent("raceId")),
    ("driver_id", ent("driverId")),
    ("stop_number", corto("stop")),
    ("lap_number", corto("lap")),
    ("duration_ms", f"coalesce({ent('milliseconds')}, {a_ms('duration')})"),
  ], ["race_id", "driver_id", "stop_number"],
    "!isNull(race_id) && !isNull(driver_id) && stop_number >= 1 && lap_number >= 1 && duration_ms > 0"),
}

RESULTS_COLS = "resultId,raceId,driverId,constructorId,number,grid,position,positionText,positionOrder,points,laps,time,milliseconds,fastestLap,rank,fastestLapTime,fastestLapSpeed,statusId"
RESULTS_EXPR = [
    ("result_id", ent("resultId")),
    ("race_id", ent("raceId")),
    ("driver_id", ent("driverId")),
    ("constructor_id", ent("constructorId")),
    ("car_number", corto("number")),
    ("grid_position", f"coalesce({corto('grid')}, toShort(0))"),
    ("final_position", corto("position")),
    ("position_text", f"left({limpio('positionText')}, 10)"),
    ("position_order", corto("positionOrder")),
    ("points", dec("points", 6, 2)),
    ("laps_completed", f"coalesce({corto('laps')}, toShort(0))"),
    ("race_time_ms", f"toLong({limpio('milliseconds')})"),
    ("fastest_lap_number", corto("fastestLap")),
    ("fastest_lap_rank", corto("rank")),
    ("fastest_lap_ms", f"iif(isNull({limpio('fastestLapTime')}), toInteger(null()), {a_ms('fastestLapTime')})"),
    ("fastest_lap_speed_kph", dec("fastestLapSpeed", 6, 3)),
    ("status_id", ent("statusId")),
]

def proyeccion(cols):
    c = cols.split(",")
    return ["source(output("] + [f"          {{{x}}} as string" + ("," if i < len(c) - 1 else "") for i, x in enumerate(c)] + \
           ["     ),", "     allowSchemaDrift: true,", "     validateSchema: false,",
            "     isolationLevel: 'READ_UNCOMMITTED',", "     format: 'table') ~> bronze"]

def derive(entrada, exprs, nombre):
    lines = [f"{entrada} derive("]
    lines += [f"          {c} = {e}" + ("," if i < len(exprs) - 1 else ")") for i, (c, e) in enumerate(exprs)]
    lines[-1] += f" ~> {nombre}"
    return lines

def select(entrada, cols, nombre):
    return [f"{entrada} select(mapColumn("] + [f"          {c}" + ("," if i < len(cols) - 1 else "") for i, c in enumerate(cols)] + \
           ["     ),", "     skipDuplicateMapInputs: true,", f"     skipDuplicateMapOutputs: true) ~> {nombre}"]

def aggregate(entrada, claves, nombre):
    cond = " && ".join(f"name != '{k}'" for k in claves)
    return [f"{entrada} aggregate(groupBy({', '.join(claves)}),",
            f"     each(match({cond}), $$ = first($$))) ~> {nombre}"]

def sink(entrada, nombre):
    return [f"{entrada} sink(allowSchemaDrift: true,", "     validateSchema: false,", "     deletable:false,",
            "     insertable:true,", "     updateable:false,", "     upsertable:false,", "     truncate:true,",
            "     format: 'table',", "     skipDuplicateMapInputs: true,", "     skipDuplicateMapOutputs: true,",
            f"     errorHandlingOption: 'stopOnFirstError') ~> {nombre}"]

def guardar_df(t, lines, transf, sinks):
    df = {"name": f"df_silver_{t}", "properties": {"folder": {"name": "silver"}, "type": "MappingDataFlow",
          "typeProperties": {
            "sources": [{"dataset": {"referenceName": f"bronze_{t}", "type": "DatasetReference"}, "name": "bronze"}],
            "sinks": sinks,
            "transformations": [{"name": n} for n in transf],
            "scriptLines": lines}}}
    json.dump(df, open(f"dataflow/df_silver_{t}.json", "w"), indent=4)
    print("data flow:", f"df_silver_{t}")

os.makedirs("dataflow", exist_ok=True); os.makedirs("pipeline", exist_ok=True); os.makedirs("dataset", exist_ok=True)

# ---- 6 tablas simples: bronze -> derivedColumn -> select -> filter -> aggregate -> silver
for t, (cols, exprs, claves, filtro) in T.items():
    lines = proyeccion(cols)
    lines += derive("bronze", exprs, "limpiarColumnas")
    lines += select("limpiarColumnas", [c for c, _ in exprs], "elegirColumnas")
    lines += [f"elegirColumnas filter({filtro}) ~> filtrarValidos"]
    lines += aggregate("filtrarValidos", claves, "quitarDuplicados")
    lines += sink("quitarDuplicados", "silver")
    guardar_df(t, lines, ["limpiarColumnas", "elegirColumnas", "filtrarValidos", "quitarDuplicados"],
               [{"dataset": {"referenceName": f"silver_{t}", "type": "DatasetReference"}, "name": "silver"}])

# ---- results: con division condicional hacia cuarentena
regla_mala = ("isNull(result_id) || isNull(points) || points < 0 || isNull(position_order) || "
              "isNull(race_id) || isNull(driver_id) || isNull(constructor_id) || isNull(status_id)")
lines = proyeccion(RESULTS_COLS)
lines += derive("bronze", RESULTS_EXPR, "limpiarColumnas")
lines += [f"limpiarColumnas split({regla_mala},", "     disjoint: false) ~> dividirCalidad@(cuarentena, validos)"]
# rama validos
lines += select("dividirCalidad@validos", [c for c, _ in RESULTS_EXPR], "elegirColumnas")
lines += aggregate("elegirColumnas", ["result_id"], "quitarDuplicados")
lines += sink("quitarDuplicados", "silver")
# rama cuarentena
lines += derive("dividirCalidad@cuarentena", [
    ("raw_result_id", "left({resultId}, 50)"),
    ("raw_race_id", "left({raceId}, 50)"),
    ("raw_driver_id", "left({driverId}, 50)"),
    ("raw_constructor_id", "left({constructorId}, 50)"),
    ("raw_points", "left({points}, 50)"),
    ("quarantine_reason", "case(isNull(result_id), 'result_id invalido', isNull(points), 'points invalido', "
                          "points < 0, 'points negativo', isNull(position_order), 'position_order nulo', 'clave foranea nula')"),
    ("_source_file", "'results.csv'"),
], "motivoCuarentena")
lines += select("motivoCuarentena", ["raw_result_id", "raw_race_id", "raw_driver_id", "raw_constructor_id",
                                     "raw_points", "quarantine_reason", "_source_file"], "elegirCuarentena")
lines += sink("elegirCuarentena", "cuarentena")
guardar_df("results", lines,
           ["limpiarColumnas", "dividirCalidad", "elegirColumnas", "quitarDuplicados", "motivoCuarentena", "elegirCuarentena"],
           [{"dataset": {"referenceName": "silver_results", "type": "DatasetReference"}, "name": "silver"},
            {"dataset": {"referenceName": "silver_quarantine_results", "type": "DatasetReference"}, "name": "cuarentena"}])

# ---- dataset de cuarentena
json.dump({"name": "silver_quarantine_results", "properties": {
    "linkedServiceName": {"referenceName": "ls_sql_dw", "type": "LinkedServiceReference"},
    "folder": {"name": "silver"}, "annotations": [], "type": "AzureSqlTable", "schema": [],
    "typeProperties": {"schema": "silver", "table": "quarantine_results"}},
    "type": "Microsoft.DataFactory/factories/datasets"}, open("dataset/silver_quarantine_results.json", "w"), indent=4)
print("dataset: silver_quarantine_results")

# ---- pipeline pl_silver
orden = ["circuits", "constructors", "drivers", "races", "status", "results", "pit_stops"]
acts = []
for i, t in enumerate(orden):
    acts.append({"name": f"Flujo_silver_{t}", "type": "ExecuteDataFlow",
                 "dependsOn": [] if i == 0 else [{"activity": f"Flujo_silver_{orden[i-1]}", "dependencyConditions": ["Succeeded"]}],
                 "policy": {"timeout": "0.12:00:00", "retry": 0, "retryIntervalInSeconds": 30, "secureOutput": False, "secureInput": False},
                 "userProperties": [],
                 "typeProperties": {"dataflow": {"referenceName": f"df_silver_{t}", "type": "DataFlowReference"},
                                    "compute": {"coreCount": 8, "computeType": "General"}, "traceLevel": "Fine"}})
json.dump({"name": "pl_silver", "properties": {"activities": acts, "folder": {"name": "silver"}, "annotations": []}},
          open("pipeline/pl_silver.json", "w"), indent=4)
print("pipeline: pl_silver")
