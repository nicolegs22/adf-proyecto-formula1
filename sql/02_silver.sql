-- =====================================================================
-- 02 - CAPA SILVER: datos limpios y tipados + cuarentena de resultados
-- Ejecutar DESPUES de capa_gold_parte1.sql (crea silver.quarantine_results)
-- Limpieza aplicada:
--   * '\N' (nulo del dataset Ergast) -> NULL
--   * TRIM de textos, conversion de tipos con TRY_CAST
--   * Eliminacion de duplicados por clave de negocio
--   * Tiempos 'm:ss.mmm' -> milisegundos
--   * Resultados invalidos -> silver.quarantine_results (con motivo)
-- =====================================================================

-- ---------- Tablas silver ----------
IF OBJECT_ID('silver.circuits') IS NULL
CREATE TABLE silver.circuits (
    circuit_id INT NOT NULL PRIMARY KEY, circuit_ref VARCHAR(60) NOT NULL,
    circuit_name VARCHAR(120) NOT NULL, [location] VARCHAR(80) NOT NULL,
    country VARCHAR(60) NOT NULL, latitude DECIMAL(9,6) NULL,
    longitude DECIMAL(9,6) NULL, altitude_m INT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.constructors') IS NULL
CREATE TABLE silver.constructors (
    constructor_id INT NOT NULL PRIMARY KEY, constructor_ref VARCHAR(60) NOT NULL,
    constructor_name VARCHAR(100) NOT NULL, nationality VARCHAR(60) NOT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.drivers') IS NULL
CREATE TABLE silver.drivers (
    driver_id INT NOT NULL PRIMARY KEY, driver_ref VARCHAR(60) NOT NULL,
    permanent_number SMALLINT NULL, driver_code CHAR(3) NULL,
    forename VARCHAR(60) NOT NULL, surname VARCHAR(60) NOT NULL,
    dob DATE NULL, nationality VARCHAR(60) NOT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.races') IS NULL
CREATE TABLE silver.races (
    race_id INT NOT NULL PRIMARY KEY, season_year SMALLINT NOT NULL,
    round_number TINYINT NOT NULL, circuit_id INT NOT NULL,
    race_name VARCHAR(120) NOT NULL, race_date DATE NOT NULL, race_time_utc TIME(0) NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.status') IS NULL
CREATE TABLE silver.status (
    status_id INT NOT NULL PRIMARY KEY, status_description VARCHAR(80) NOT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.results') IS NULL
CREATE TABLE silver.results (
    result_id INT NOT NULL PRIMARY KEY, race_id INT NOT NULL, driver_id INT NOT NULL,
    constructor_id INT NOT NULL, car_number SMALLINT NULL, grid_position SMALLINT NOT NULL,
    final_position SMALLINT NULL, position_text VARCHAR(10) NULL, position_order SMALLINT NOT NULL,
    points DECIMAL(6,2) NOT NULL, laps_completed SMALLINT NOT NULL,
    race_time_ms BIGINT NULL, fastest_lap_number SMALLINT NULL, fastest_lap_rank SMALLINT NULL,
    fastest_lap_ms INT NULL, fastest_lap_speed_kph DECIMAL(6,3) NULL, status_id INT NOT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME()
);

IF OBJECT_ID('silver.pit_stops') IS NULL
CREATE TABLE silver.pit_stops (
    race_id INT NOT NULL, driver_id INT NOT NULL, stop_number TINYINT NOT NULL,
    lap_number SMALLINT NOT NULL, stop_time_of_day TIME(0) NULL, duration_ms INT NOT NULL,
    _loaded_at DATETIME2(0) NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_silver_pit_stops PRIMARY KEY (race_id, driver_id, stop_number)
);
GO

