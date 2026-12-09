-- =====================================================================
-- 03 - SOPORTE PARA LA CARGA GOLD (ejecutar DESPUES de 02_silver.sql)
--   * Vistas silver que alimentan los Data Flows de hechos y dim_date
--   * gold.sp_reset_gold  : vacia hechos y dimensiones (orden por FK)
--   * gold.sp_post_load   : completa race_time_utc y devuelve conteos
-- =====================================================================

-- Fechas de carrera para dim_date
CREATE OR ALTER VIEW silver.vw_race_dates AS
SELECT DISTINCT race_date AS full_date
FROM silver.races;
GO

-- Origen de fact_race_results (claves de negocio con prefijo bk_)
CREATE OR ALTER VIEW silver.vw_fact_race_results_src AS
SELECT  r.result_id,
        r.race_id        AS bk_race_id,
        r.driver_id      AS bk_driver_id,
        r.constructor_id AS bk_constructor_id,
        ra.circuit_id    AS bk_circuit_id,
        r.status_id      AS bk_status_id,
        ra.race_date,
        d.dob,
        r.grid_position,
        r.final_position,
        r.position_order,
        r.points,
        r.laps_completed,
        r.race_time_ms,
        r.fastest_lap_ms,
        r.fastest_lap_speed_kph
FROM silver.results r
JOIN silver.races   ra ON ra.race_id  = r.race_id
JOIN silver.drivers d  ON d.driver_id = r.driver_id;
GO

-- Origen de fact_pit_stops: la escuderia se obtiene de results (pit_stops no la trae)
CREATE OR ALTER VIEW silver.vw_fact_pit_stops_src AS
SELECT  p.race_id        AS bk_race_id,
        p.driver_id      AS bk_driver_id,
        c.constructor_id AS bk_constructor_id,
        ra.circuit_id    AS bk_circuit_id,
        ra.race_date,
        p.stop_number,
        p.lap_number,
        p.duration_ms
FROM silver.pit_stops p
JOIN silver.races ra ON ra.race_id = p.race_id
OUTER APPLY (
    SELECT MIN(r.constructor_id) AS constructor_id
    FROM silver.results r
    WHERE r.race_id = p.race_id AND r.driver_id = p.driver_id
) c;
GO

-- Vacia la capa gold antes de recargar (hijos primero, luego padres)
CREATE OR ALTER PROCEDURE gold.sp_reset_gold
AS
BEGIN
    SET NOCOUNT ON;
    DELETE FROM gold.fact_pit_stops;
    DELETE FROM gold.fact_race_results;
    DELETE FROM gold.dim_date;
    DELETE FROM gold.dim_race;
    DELETE FROM gold.dim_driver;
    DELETE FROM gold.dim_constructor;
    DELETE FROM gold.dim_circuit;
    DELETE FROM gold.dim_status;

    -- Reinicia los IDENTITY solo si ya se usaron (para que los SK empiecen en 1)
    DECLARE @t NVARCHAR(200), @sql NVARCHAR(400);
    DECLARE cur CURSOR LOCAL FAST_FORWARD FOR
        SELECT QUOTENAME(SCHEMA_NAME(o.schema_id)) + '.' + QUOTENAME(o.name)
        FROM sys.identity_columns ic
        JOIN sys.objects o ON o.object_id = ic.object_id
        WHERE SCHEMA_NAME(o.schema_id) = 'gold' AND ic.last_value IS NOT NULL;
    OPEN cur;
    FETCH NEXT FROM cur INTO @t;
    WHILE @@FETCH_STATUS = 0
    BEGIN
        SET @sql = N'DBCC CHECKIDENT (''' + @t + N''', RESEED, 0) WITH NO_INFOMSGS;';
        EXEC sp_executesql @sql;
        FETCH NEXT FROM cur INTO @t;
    END
    CLOSE cur; DEALLOCATE cur;
END;
GO

-- Post-carga: hora de la carrera (tipo TIME) y resumen de filas
CREATE OR ALTER PROCEDURE gold.sp_post_load
AS
BEGIN
    SET NOCOUNT ON;
    UPDATE d SET d.race_time_utc = s.race_time_utc
    FROM gold.dim_race d
    JOIN silver.races s ON s.race_id = d.race_id;

    SELECT 'dim_date' AS tabla, COUNT(*) AS filas FROM gold.dim_date
    UNION ALL SELECT 'dim_race', COUNT(*) FROM gold.dim_race
    UNION ALL SELECT 'dim_driver', COUNT(*) FROM gold.dim_driver
    UNION ALL SELECT 'dim_constructor', COUNT(*) FROM gold.dim_constructor
    UNION ALL SELECT 'dim_circuit', COUNT(*) FROM gold.dim_circuit
    UNION ALL SELECT 'dim_status', COUNT(*) FROM gold.dim_status
    UNION ALL SELECT 'fact_race_results', COUNT(*) FROM gold.fact_race_results
    UNION ALL SELECT 'fact_pit_stops', COUNT(*) FROM gold.fact_pit_stops;
END;
GO
