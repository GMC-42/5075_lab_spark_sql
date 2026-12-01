-- 1. Registrar el CSV de HDFS como vista temporal.
-- header usa la primera fila como cabecera e inferSchema deduce los tipos.
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);

-- 2. Crear el resumen en Parquet, particionado por zona.
-- Se excluyen los envíos sin temperatura o con retraso negativo.
CREATE TABLE IF NOT EXISTS resumen_rutas
USING parquet
PARTITIONED BY (zona)
LOCATION 'hdfs://namenode:9000/datos/curated/resumen_rutas/'
AS
SELECT
    id_ruta,
    zona,
    COUNT(id_envio) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 3. Mostrar el plan de ejecución de la consulta de agregación.
EXPLAIN EXTENDED
SELECT
    id_ruta,
    zona,
    COUNT(id_envio) AS total_envios,
    ROUND(AVG(retraso_min), 2) AS retraso_medio_min,
    ROUND(AVG(temperatura_c), 2) AS temp_media_c
FROM telemetria_raw
WHERE temperatura_c IS NOT NULL
  AND retraso_min >= 0
GROUP BY id_ruta, zona;

-- 4. Consultar las diez combinaciones de ruta y zona con mayor retraso medio.
SELECT
    id_ruta,
    zona,
    total_envios,
    retraso_medio_min,
    temp_media_c
FROM resumen_rutas
ORDER BY retraso_medio_min DESC
LIMIT 10;