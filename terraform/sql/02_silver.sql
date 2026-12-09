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

-- ---------- Funcion auxiliar: 'm:ss.mmm' o 'ss.mmm' -> milisegundos ----------
CREATE OR ALTER FUNCTION silver.fn_time_to_ms (@t NVARCHAR(50))
RETURNS INT
AS
BEGIN
    DECLARE @v NVARCHAR(50) = NULLIF(LTRIM(RTRIM(@t)), N'\N');
    IF @v IS NULL OR @v = N'' RETURN NULL;
    IF CHARINDEX(N':', @v) > 0
        RETURN TRY_CAST(LEFT(@v, CHARINDEX(N':', @v) - 1) AS INT) * 60000
             + CAST(TRY_CAST(SUBSTRING(@v, CHARINDEX(N':', @v) + 1, 20) AS DECIMAL(9,3)) * 1000 AS INT);
    RETURN CAST(TRY_CAST(@v AS DECIMAL(9,3)) * 1000 AS INT);
END;
GO

-- ---------- Procedimiento de carga Bronze -> Silver ----------
CREATE OR ALTER PROCEDURE silver.sp_load_silver
AS
BEGIN
    SET NOCOUNT ON;

    -- Orden: primero hijos (FK logicas), luego padres
    TRUNCATE TABLE silver.pit_stops;
    TRUNCATE TABLE silver.results;
    TRUNCATE TABLE silver.races;
    TRUNCATE TABLE silver.drivers;
    TRUNCATE TABLE silver.constructors;
    TRUNCATE TABLE silver.circuits;
    TRUNCATE TABLE silver.status;
    DELETE FROM silver.quarantine_results WHERE _source_file = 'results.csv';

    -- STATUS
    INSERT INTO silver.status (status_id, status_description)
    SELECT status_id, status_description FROM (
        SELECT TRY_CAST(statusId AS INT) AS status_id,
               LEFT(LTRIM(RTRIM(status)), 80) AS status_description,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(statusId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.status
    ) s WHERE rn = 1 AND status_id IS NOT NULL AND status_description IS NOT NULL;

    -- CIRCUITS
    INSERT INTO silver.circuits (circuit_id, circuit_ref, circuit_name, [location], country, latitude, longitude, altitude_m)
    SELECT circuit_id, circuit_ref, circuit_name, [location], country, latitude, longitude, altitude_m FROM (
        SELECT TRY_CAST(circuitId AS INT)                                   AS circuit_id,
               LEFT(LTRIM(RTRIM(circuitRef)), 60)                           AS circuit_ref,
               LEFT(LTRIM(RTRIM(name)), 120)                                AS circuit_name,
               LEFT(COALESCE(NULLIF(LTRIM(RTRIM(location)), N'\N'), 'Unknown'), 80) AS [location],
               LEFT(COALESCE(NULLIF(LTRIM(RTRIM(country)),  N'\N'), 'Unknown'), 60) AS country,
               TRY_CAST(NULLIF(lat, N'\N') AS DECIMAL(9,6))                 AS latitude,
               TRY_CAST(NULLIF(lng, N'\N') AS DECIMAL(9,6))                 AS longitude,
               TRY_CAST(NULLIF(alt, N'\N') AS INT)                          AS altitude_m,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(circuitId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.circuits
    ) c WHERE rn = 1 AND circuit_id IS NOT NULL;

    -- CONSTRUCTORS
    INSERT INTO silver.constructors (constructor_id, constructor_ref, constructor_name, nationality)
    SELECT constructor_id, constructor_ref, constructor_name, nationality FROM (
        SELECT TRY_CAST(constructorId AS INT)                               AS constructor_id,
               LEFT(LTRIM(RTRIM(constructorRef)), 60)                       AS constructor_ref,
               LEFT(LTRIM(RTRIM(name)), 100)                                AS constructor_name,
               LEFT(COALESCE(NULLIF(LTRIM(RTRIM(nationality)), N'\N'), 'Unknown'), 60) AS nationality,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(constructorId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.constructors
    ) c WHERE rn = 1 AND constructor_id IS NOT NULL;

    -- DRIVERS
    INSERT INTO silver.drivers (driver_id, driver_ref, permanent_number, driver_code, forename, surname, dob, nationality)
    SELECT driver_id, driver_ref, permanent_number, driver_code, forename, surname, dob, nationality FROM (
        SELECT TRY_CAST(driverId AS INT)                                    AS driver_id,
               LEFT(LTRIM(RTRIM(driverRef)), 60)                            AS driver_ref,
               TRY_CAST(NULLIF(number, N'\N') AS SMALLINT)                  AS permanent_number,
               CASE WHEN LEN(NULLIF(LTRIM(RTRIM(code)), N'\N')) = 3
                    THEN UPPER(LTRIM(RTRIM(code))) END                      AS driver_code,
               LEFT(LTRIM(RTRIM(forename)), 60)                             AS forename,
               LEFT(LTRIM(RTRIM(surname)), 60)                              AS surname,
               TRY_CAST(NULLIF(dob, N'\N') AS DATE)                         AS dob,
               LEFT(COALESCE(NULLIF(LTRIM(RTRIM(nationality)), N'\N'), 'Unknown'), 60) AS nationality,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(driverId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.drivers
    ) d WHERE rn = 1 AND driver_id IS NOT NULL;

    -- RACES (solo carreras con circuito valido)
    INSERT INTO silver.races (race_id, season_year, round_number, circuit_id, race_name, race_date, race_time_utc)
    SELECT race_id, season_year, round_number, circuit_id, race_name, race_date, race_time_utc FROM (
        SELECT TRY_CAST(raceId AS INT)                                      AS race_id,
               TRY_CAST(year AS SMALLINT)                                   AS season_year,
               TRY_CAST(round AS TINYINT)                                   AS round_number,
               TRY_CAST(circuitId AS INT)                                   AS circuit_id,
               LEFT(LTRIM(RTRIM(name)), 120)                                AS race_name,
               TRY_CAST(NULLIF(date, N'\N') AS DATE)                        AS race_date,
               TRY_CAST(NULLIF(time, N'\N') AS TIME(0))                     AS race_time_utc,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(raceId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.races
    ) r
    WHERE rn = 1 AND race_id IS NOT NULL AND race_date IS NOT NULL
      AND EXISTS (SELECT 1 FROM silver.circuits c WHERE c.circuit_id = r.circuit_id);

    -- RESULTS: primero tipamos todo y evaluamos la calidad
    ;WITH typed AS (
        SELECT b.resultId, b.raceId, b.driverId, b.constructorId, b.points,
               TRY_CAST(b.resultId AS INT)                                  AS result_id,
               TRY_CAST(b.raceId AS INT)                                    AS race_id,
               TRY_CAST(b.driverId AS INT)                                  AS driver_id,
               TRY_CAST(b.constructorId AS INT)                             AS constructor_id,
               TRY_CAST(NULLIF(b.number, N'\N') AS SMALLINT)                AS car_number,
               TRY_CAST(NULLIF(b.grid, N'\N') AS SMALLINT)                  AS grid_position,
               TRY_CAST(NULLIF(b.position, N'\N') AS SMALLINT)              AS final_position,
               LEFT(NULLIF(LTRIM(RTRIM(b.positionText)), N'\N'), 10)        AS position_text,
               TRY_CAST(NULLIF(b.positionOrder, N'\N') AS SMALLINT)         AS position_order,
               TRY_CAST(NULLIF(b.points, N'\N') AS DECIMAL(6,2))            AS points_num,
               COALESCE(TRY_CAST(NULLIF(b.laps, N'\N') AS SMALLINT), 0)     AS laps_completed,
               TRY_CAST(NULLIF(b.milliseconds, N'\N') AS BIGINT)            AS race_time_ms,
               TRY_CAST(NULLIF(b.fastestLap, N'\N') AS SMALLINT)            AS fastest_lap_number,
               TRY_CAST(NULLIF(b.rank, N'\N') AS SMALLINT)                  AS fastest_lap_rank,
               silver.fn_time_to_ms(b.fastestLapTime)                       AS fastest_lap_ms,
               TRY_CAST(NULLIF(b.fastestLapSpeed, N'\N') AS DECIMAL(6,3))   AS fastest_lap_speed_kph,
               TRY_CAST(b.statusId AS INT)                                  AS status_id,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(b.resultId AS INT) ORDER BY (SELECT 0)) AS rn
        FROM bronze.results b
    ),
    checked AS (
        SELECT t.*,
               CASE
                   WHEN t.result_id IS NULL                       THEN 'result_id invalido'
                   WHEN t.rn > 1                                  THEN 'result_id duplicado'
                   WHEN t.points_num IS NULL                      THEN 'points invalido'
                   WHEN t.points_num < 0                          THEN 'points negativo'
                   WHEN t.position_order IS NULL                  THEN 'position_order nulo'
                   WHEN NOT EXISTS (SELECT 1 FROM silver.races r        WHERE r.race_id = t.race_id)               THEN 'race_id sin carrera'
                   WHEN NOT EXISTS (SELECT 1 FROM silver.drivers d      WHERE d.driver_id = t.driver_id)           THEN 'driver_id sin piloto'
                   WHEN NOT EXISTS (SELECT 1 FROM silver.constructors c WHERE c.constructor_id = t.constructor_id) THEN 'constructor_id sin escuderia'
                   WHEN NOT EXISTS (SELECT 1 FROM silver.status s       WHERE s.status_id = t.status_id)           THEN 'status_id sin estado'
               END AS reason
        FROM typed t
    )
    SELECT * INTO #results_checked FROM checked;

    INSERT INTO silver.quarantine_results
        (raw_result_id, raw_race_id, raw_driver_id, raw_constructor_id, raw_points, quarantine_reason, _source_file)
    SELECT LEFT(resultId,50), LEFT(raceId,50), LEFT(driverId,50), LEFT(constructorId,50), LEFT(points,50), reason, 'results.csv'
    FROM #results_checked WHERE reason IS NOT NULL;

    INSERT INTO silver.results
        (result_id, race_id, driver_id, constructor_id, car_number, grid_position, final_position, position_text,
         position_order, points, laps_completed, race_time_ms, fastest_lap_number, fastest_lap_rank,
         fastest_lap_ms, fastest_lap_speed_kph, status_id)
    SELECT result_id, race_id, driver_id, constructor_id, car_number, COALESCE(grid_position, 0), final_position, position_text,
           position_order, points_num, laps_completed, race_time_ms, fastest_lap_number, fastest_lap_rank,
           fastest_lap_ms, fastest_lap_speed_kph, status_id
    FROM #results_checked WHERE reason IS NULL;

    DROP TABLE #results_checked;

    -- PIT STOPS (solo de carreras y pilotos validos, duracion > 0)
    INSERT INTO silver.pit_stops (race_id, driver_id, stop_number, lap_number, stop_time_of_day, duration_ms)
    SELECT race_id, driver_id, stop_number, lap_number, stop_time_of_day, duration_ms FROM (
        SELECT TRY_CAST(raceId AS INT)                                      AS race_id,
               TRY_CAST(driverId AS INT)                                    AS driver_id,
               TRY_CAST(stop AS TINYINT)                                    AS stop_number,
               TRY_CAST(lap AS SMALLINT)                                    AS lap_number,
               TRY_CAST(NULLIF(time, N'\N') AS TIME(0))                     AS stop_time_of_day,
               COALESCE(TRY_CAST(NULLIF(milliseconds, N'\N') AS INT), silver.fn_time_to_ms(duration)) AS duration_ms,
               ROW_NUMBER() OVER (PARTITION BY TRY_CAST(raceId AS INT), TRY_CAST(driverId AS INT), TRY_CAST(stop AS TINYINT)
                                  ORDER BY (SELECT 0)) AS rn
        FROM bronze.pit_stops
    ) p
    WHERE rn = 1 AND race_id IS NOT NULL AND driver_id IS NOT NULL
      AND stop_number >= 1 AND lap_number >= 1 AND duration_ms > 0
      AND EXISTS (SELECT 1 FROM silver.races r   WHERE r.race_id = p.race_id)
      AND EXISTS (SELECT 1 FROM silver.drivers d WHERE d.driver_id = p.driver_id);

    -- Resumen de la carga (sirve como evidencia)
    SELECT 'bronze.results' AS tabla, COUNT(*) AS filas FROM bronze.results
    UNION ALL SELECT 'silver.results', COUNT(*) FROM silver.results
    UNION ALL SELECT 'silver.quarantine_results', COUNT(*) FROM silver.quarantine_results
    UNION ALL SELECT 'silver.races', COUNT(*) FROM silver.races
    UNION ALL SELECT 'silver.drivers', COUNT(*) FROM silver.drivers
    UNION ALL SELECT 'silver.constructors', COUNT(*) FROM silver.constructors
    UNION ALL SELECT 'silver.circuits', COUNT(*) FROM silver.circuits
    UNION ALL SELECT 'silver.status', COUNT(*) FROM silver.status
    UNION ALL SELECT 'silver.pit_stops', COUNT(*) FROM silver.pit_stops;
END;
GO
