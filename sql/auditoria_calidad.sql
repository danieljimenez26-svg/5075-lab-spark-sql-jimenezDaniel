-- 1. Cargar telemetria_envios.csv desde HDFS como vista temporal
CREATE OR REPLACE TEMPORARY VIEW raw_telemetria
USING csv
OPTIONS (
  path "hdfs://namenode:9000/datos/raw/telemetria_envios.csv",
  header "true",
  inferSchema "true"
);

-- 2. Persistir registros defectuosos en Parquet dentro de la capa de cuarentena
INSERT OVERWRITE DIRECTORY 'hdfs://namenode:9000/datos/cuarentena/batch_rechazados/'
USING parquet
SELECT
  *,
  CASE
    WHEN temperatura_c IS NULL AND retraso_min < 0 THEN 'MULTIPLE'
    WHEN temperatura_c IS NULL THEN 'TEMP_NULA'
    WHEN retraso_min < 0 THEN 'RETRASO_NEGATIVO'
  END AS motivo_rechazo
FROM raw_telemetria
WHERE temperatura_c IS NULL OR retraso_min < 0;

-- 3. Consulta resumen de KPI de integridad del dato
SELECT
  COUNT(*) AS total_registros_leidos,
  SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) AS registros_validos,
  SUM(CASE WHEN temperatura_c IS NULL OR retraso_min < 0 THEN 1 ELSE 0 END) AS registros_cuarentena,
  ROUND(
    (SUM(CASE WHEN temperatura_c IS NOT NULL AND retraso_min >= 0 THEN 1 ELSE 0 END) * 100.0) / COUNT(*),
    2
  ) AS porcentaje_integridad
FROM raw_telemetria;