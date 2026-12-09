-- ============================================================================
-- CAPA GOLD - PARTE 2 (EXTENSIÓN PAREJAS: 3 TABLAS DE HECHOS ADICIONALES)
-- ============================================================================
-- Alcance:
--   - Esquema: gold
--   - Verificación / creación idempotente de las 6 dimensiones conformadas
--     de las que dependen estas 3 tablas de hechos:
--       dim_date, dim_race, dim_driver, dim_constructor, dim_circuit, dim_status
--   - Tablas de hechos (3):
--       gold.fact_qualifying, gold.fact_sprint_results, gold.fact_lap_times
--
-- Nota de ejecución:
--   - Parejas: ejecutar primero capa_gold_parte1.sql y luego capa_gold_parte2.sql.
--   - Como las dimensiones usan IF OBJECT_ID(...) IS NULL, NO falla si ya fueron
--     creadas en Parte 1, y también funciona si se ejecuta solo en una BD limpia.
-- ============================================================================

-- ----------------------------------------------------------------------------
-- 0. ESQUEMA
-- ----------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = N'gold')
    EXEC(N'CREATE SCHEMA gold');
GO

-- ----------------------------------------------------------------------------
-- 1. DIMENSIONES CONFORMADAS REQUERIDAS POR qualifying, sprint Y lap_times
--    (Creación idempotente: se omiten si ya existen desde capa_gold_parte1.sql)
-- ----------------------------------------------------------------------------
IF OBJECT_ID(N'gold.dim_date', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_date (
        date_sk           INT           NOT NULL PRIMARY KEY, -- Formato YYYYMMDD
        full_date         DATE          NOT NULL UNIQUE,
        [year]            SMALLINT      NOT NULL,
        decade            VARCHAR(10)   NOT NULL,             -- Ej: '2020s'
        [quarter]         TINYINT       NOT NULL CHECK ([quarter] BETWEEN 1 AND 4),
        [month]           TINYINT       NOT NULL CHECK ([month] BETWEEN 1 AND 12),
        month_name        VARCHAR(15)   NOT NULL,
        day_of_week       VARCHAR(15)   NOT NULL
    );
END;
GO

IF OBJECT_ID(N'gold.dim_race', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_race (
        race_sk           INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        race_id           INT               NOT NULL UNIQUE,  -- Business Key (BK)
        season_year       SMALLINT          NOT NULL,
        round_number      TINYINT           NOT NULL,
        race_name         VARCHAR(120)      NOT NULL,
        race_date         DATE              NOT NULL,
        race_time_utc     TIME(0)           NULL
    );
END;
GO

IF OBJECT_ID(N'gold.dim_driver', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_driver (
        driver_sk         INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        driver_id         INT               NOT NULL UNIQUE,  -- Business Key (BK)
        driver_ref        VARCHAR(60)       NOT NULL,
        permanent_number  SMALLINT          NULL,
        driver_code       CHAR(3)           NULL,
        forename          VARCHAR(60)       NOT NULL,
        surname           VARCHAR(60)       NOT NULL,
        full_name         VARCHAR(125)      NOT NULL,
        dob               DATE              NULL,
        nationality       VARCHAR(60)       NOT NULL DEFAULT 'Unknown'
    );
END;
GO

IF OBJECT_ID(N'gold.dim_constructor', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_constructor (
        constructor_sk    INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        constructor_id    INT               NOT NULL UNIQUE,  -- Business Key (BK)
        constructor_ref   VARCHAR(60)       NOT NULL,
        constructor_name  VARCHAR(100)      NOT NULL,
        nationality       VARCHAR(60)       NOT NULL DEFAULT 'Unknown'
    );
END;
GO

IF OBJECT_ID(N'gold.dim_circuit', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_circuit (
        circuit_sk        INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        circuit_id        INT               NOT NULL UNIQUE,  -- Business Key (BK)
        circuit_ref       VARCHAR(60)       NOT NULL,
        circuit_name      VARCHAR(120)      NOT NULL,
        [location]        VARCHAR(80)       NOT NULL,
        country           VARCHAR(60)       NOT NULL,
        latitude          DECIMAL(9,6)      NULL,
        longitude         DECIMAL(9,6)      NULL,
        altitude_m        INT               NULL
    );
END;
GO

-- Requerida específicamente por gold.fact_sprint_results
IF OBJECT_ID(N'gold.dim_status', N'U') IS NULL
BEGIN
    CREATE TABLE gold.dim_status (
        status_sk          INT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        status_id          INT               NOT NULL UNIQUE, -- Business Key (BK)
        status_description VARCHAR(80)       NOT NULL,
        status_category    VARCHAR(30)       NOT NULL,        -- Finished / Mechanical / Accident / Other
        is_finished_flag   BIT               NOT NULL
    );
END;
GO

-- ----------------------------------------------------------------------------
-- 2. TABLAS DE HECHOS - PARTE 2 (EXTENSIÓN PARA PAREJAS)
-- ----------------------------------------------------------------------------
-- Dependencias de fact_qualifying:
--   dim_race, dim_date, dim_driver, dim_constructor, dim_circuit
IF OBJECT_ID(N'gold.fact_qualifying', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_qualifying (
        qualifying_sk        BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        qualify_id           INT                  NOT NULL UNIQUE, -- Dimensión degenerada (BK)
        race_sk              INT                  NOT NULL,
        date_sk              INT                  NOT NULL,
        driver_sk            INT                  NOT NULL,
        constructor_sk       INT                  NOT NULL,
        circuit_sk           INT                  NOT NULL,
        car_number           SMALLINT             NULL,
        qualifying_position  SMALLINT             NOT NULL CHECK (qualifying_position >= 1),
        q1_ms                INT                  NULL CHECK (q1_ms > 0),
        q2_ms                INT                  NULL CHECK (q2_ms > 0),
        q3_ms                INT                  NULL CHECK (q3_ms > 0),
        best_qualifying_ms   INT                  NULL CHECK (best_qualifying_ms > 0),
        reached_q2           TINYINT              NOT NULL CHECK (reached_q2 IN (0, 1)),
        reached_q3           TINYINT              NOT NULL CHECK (reached_q3 IN (0, 1)),
        is_pole_position     TINYINT              NOT NULL CHECK (is_pole_position IN (0, 1)),
        _loaded_at           DATETIME2(0)         NOT NULL DEFAULT SYSUTCDATETIME(),

        CONSTRAINT fk_fact_quali_race        FOREIGN KEY (race_sk)        REFERENCES gold.dim_race(race_sk),
        CONSTRAINT fk_fact_quali_date        FOREIGN KEY (date_sk)        REFERENCES gold.dim_date(date_sk),
        CONSTRAINT fk_fact_quali_driver      FOREIGN KEY (driver_sk)      REFERENCES gold.dim_driver(driver_sk),
        CONSTRAINT fk_fact_quali_constructor FOREIGN KEY (constructor_sk) REFERENCES gold.dim_constructor(constructor_sk),
        CONSTRAINT fk_fact_quali_circuit     FOREIGN KEY (circuit_sk)     REFERENCES gold.dim_circuit(circuit_sk)
    );
END;
GO

-- Dependencias de fact_sprint_results:
--   dim_race, dim_date, dim_driver, dim_constructor, dim_circuit, dim_status
IF OBJECT_ID(N'gold.fact_sprint_results', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_sprint_results (
        sprint_result_sk     BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        sprint_result_id     INT                  NOT NULL UNIQUE, -- Dimensión degenerada (BK)
        race_sk              INT                  NOT NULL,
        date_sk              INT                  NOT NULL,
        driver_sk            INT                  NOT NULL,
        constructor_sk       INT                  NOT NULL,
        circuit_sk           INT                  NOT NULL,
        status_sk            INT                  NOT NULL,
        grid_position        SMALLINT             NOT NULL,
        final_position       SMALLINT             NULL,
        position_order       SMALLINT             NOT NULL,
        points               DECIMAL(6,2)         NOT NULL CHECK (points >= 0),
        laps_completed       SMALLINT             NOT NULL DEFAULT 0,
        sprint_time_ms       BIGINT               NULL,
        fastest_lap_ms       INT                  NULL,
        is_sprint_win        TINYINT              NOT NULL CHECK (is_sprint_win IN (0, 1)),
        is_dnf               TINYINT              NOT NULL CHECK (is_dnf IN (0, 1)),
        positions_gained     SMALLINT             NULL,
        _loaded_at           DATETIME2(0)         NOT NULL DEFAULT SYSUTCDATETIME(),

        CONSTRAINT fk_fact_sprint_race        FOREIGN KEY (race_sk)        REFERENCES gold.dim_race(race_sk),
        CONSTRAINT fk_fact_sprint_date        FOREIGN KEY (date_sk)        REFERENCES gold.dim_date(date_sk),
        CONSTRAINT fk_fact_sprint_driver      FOREIGN KEY (driver_sk)      REFERENCES gold.dim_driver(driver_sk),
        CONSTRAINT fk_fact_sprint_constructor FOREIGN KEY (constructor_sk) REFERENCES gold.dim_constructor(constructor_sk),
        CONSTRAINT fk_fact_sprint_circuit     FOREIGN KEY (circuit_sk)     REFERENCES gold.dim_circuit(circuit_sk),
        CONSTRAINT fk_fact_sprint_status      FOREIGN KEY (status_sk)      REFERENCES gold.dim_status(status_sk)
    );
END;
GO

-- Dependencias de fact_lap_times:
--   dim_race, dim_date, dim_driver, dim_constructor, dim_circuit
IF OBJECT_ID(N'gold.fact_lap_times', N'U') IS NULL
BEGIN
    CREATE TABLE gold.fact_lap_times (
        lap_time_sk          BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        race_sk              INT                  NOT NULL,
        date_sk              INT                  NOT NULL,
        driver_sk            INT                  NOT NULL,
        constructor_sk       INT                  NOT NULL,
        circuit_sk           INT                  NOT NULL,
        lap_number           SMALLINT             NOT NULL CHECK (lap_number >= 1),
        lap_position         SMALLINT             NOT NULL CHECK (lap_position >= 1),
        lap_time_ms          INT                  NOT NULL CHECK (lap_time_ms > 0),
        lap_time_sec         DECIMAL(8,3)         NOT NULL,
        _loaded_at           DATETIME2(0)         NOT NULL DEFAULT SYSUTCDATETIME(),

        CONSTRAINT uq_fact_lap_times_grain  UNIQUE (race_sk, driver_sk, lap_number),
        CONSTRAINT fk_fact_laps_race        FOREIGN KEY (race_sk)        REFERENCES gold.dim_race(race_sk),
        CONSTRAINT fk_fact_laps_date        FOREIGN KEY (date_sk)        REFERENCES gold.dim_date(date_sk),
        CONSTRAINT fk_fact_laps_driver      FOREIGN KEY (driver_sk)      REFERENCES gold.dim_driver(driver_sk),
        CONSTRAINT fk_fact_laps_constructor FOREIGN KEY (constructor_sk) REFERENCES gold.dim_constructor(constructor_sk),
        CONSTRAINT fk_fact_laps_circuit     FOREIGN KEY (circuit_sk)     REFERENCES gold.dim_circuit(circuit_sk)
    );
END;
GO

-- ----------------------------------------------------------------------------
-- 3. ÍNDICES ANALÍTICOS - PARTE 2 (CONSUMO DESDE TABLEAU)
-- ----------------------------------------------------------------------------
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_fact_quali_driver' AND object_id = OBJECT_ID(N'gold.fact_qualifying'))
    CREATE NONCLUSTERED INDEX ix_fact_quali_driver      ON gold.fact_qualifying (driver_sk, date_sk) INCLUDE (qualifying_position, is_pole_position, best_qualifying_ms);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_fact_quali_constructor' AND object_id = OBJECT_ID(N'gold.fact_qualifying'))
    CREATE NONCLUSTERED INDEX ix_fact_quali_constructor ON gold.fact_qualifying (constructor_sk, date_sk) INCLUDE (reached_q3, is_pole_position);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_fact_sprint_driver' AND object_id = OBJECT_ID(N'gold.fact_sprint_results'))
    CREATE NONCLUSTERED INDEX ix_fact_sprint_driver     ON gold.fact_sprint_results (driver_sk, date_sk) INCLUDE (points, is_sprint_win);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_fact_laps_race_driver' AND object_id = OBJECT_ID(N'gold.fact_lap_times'))
    CREATE NONCLUSTERED INDEX ix_fact_laps_race_driver  ON gold.fact_lap_times (race_sk, driver_sk) INCLUDE (lap_number, lap_position, lap_time_sec);
GO
IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = N'ix_fact_laps_circuit_date' AND object_id = OBJECT_ID(N'gold.fact_lap_times'))
    CREATE NONCLUSTERED INDEX ix_fact_laps_circuit_date ON gold.fact_lap_times (circuit_sk, date_sk) INCLUDE (lap_time_sec);
GO