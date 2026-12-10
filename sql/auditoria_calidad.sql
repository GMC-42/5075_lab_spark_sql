-- Registrar el CSV original de HDFS para auditar todos los registros.
CREATE OR REPLACE TEMPORARY VIEW telemetria_raw
USING csv
OPTIONS (
    path 'hdfs://namenode:9000/datos/raw/telemetria_envios.csv',
    header 'true',
    inferSchema 'true'
);

-- Guardar en Parquet los registros defectuosos y su motivo de rechazo.
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT *,
    CASE
        WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
        WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
        WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
    END AS motivo_rechazo
FROM telemetria_raw
WHERE temperatura_c IS NULL OR retraso_min < 0;

-- Contar los registros con el mismo criterio usado para la cuarentena.
WITH calidad AS (
    SELECT
        COUNT(*) AS total_registros,
        COUNT(CASE
            WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1
        END) AS registros_en_cuarentena
    FROM telemetria_raw
)
SELECT
    total_registros,
    total_registros - registros_en_cuarentena AS registros_validos,
    registros_en_cuarentena,
    ROUND(
        100.0 * (total_registros - registros_en_cuarentena)
        / NULLIF(total_registros, 0),
        2
    ) AS porcentaje_integridad
FROM calidad;