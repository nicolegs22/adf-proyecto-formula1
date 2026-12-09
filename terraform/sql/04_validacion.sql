-- =====================================================================
-- 04 - VALIDACION (capturas para el informe). Ejecutar al final.
-- =====================================================================

-- 1) Filas por capa
SELECT SCHEMA_NAME(t.schema_id) AS capa, t.name AS tabla, SUM(p.rows) AS filas
FROM sys.tables t JOIN sys.partitions p ON p.object_id = t.object_id AND p.index_id IN (0,1)
WHERE SCHEMA_NAME(t.schema_id) IN ('bronze','silver','gold')
GROUP BY SCHEMA_NAME(t.schema_id), t.name
ORDER BY 1, 2;

-- 2) Cuarentena por motivo
SELECT quarantine_reason, COUNT(*) AS filas
FROM silver.quarantine_results GROUP BY quarantine_reason;

-- 3) Relaciones (FK) del modelo estrella
SELECT fk.name AS fk, OBJECT_NAME(fk.parent_object_id) AS tabla_hechos,
       OBJECT_NAME(fk.referenced_object_id) AS dimension
FROM sys.foreign_keys fk
WHERE SCHEMA_NAME(OBJECTPROPERTY(fk.parent_object_id,'SchemaId')) = 'gold'
ORDER BY 2, 3;

-- 4) Prueba de negocio: top 10 pilotos por victorias
SELECT TOP 10 d.full_name, SUM(f.is_win) AS victorias, SUM(f.points) AS puntos
FROM gold.fact_race_results f
JOIN gold.dim_driver d ON d.driver_sk = f.driver_sk
GROUP BY d.full_name ORDER BY victorias DESC;

-- 5) Pit stop promedio por escuderia (ultimas temporadas)
SELECT TOP 10 c.constructor_name, AVG(f.duration_sec) AS pit_promedio_seg, COUNT(*) AS paradas
FROM gold.fact_pit_stops f
JOIN gold.dim_constructor c ON c.constructor_sk = f.constructor_sk
GROUP BY c.constructor_name HAVING COUNT(*) > 200
ORDER BY pit_promedio_seg;
