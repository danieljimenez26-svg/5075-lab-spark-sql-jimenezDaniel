import time
from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("EnriquecimientoStreamStaticSQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Cargar tabla estatica historica en Parquet y registrar vista temporal
    df_catalogo = spark.read.parquet("hdfs://namenode:9000/datos/curated/resumen_rutas/")
    df_catalogo.createOrReplaceTempView("catalogo_rutas")

    # 2. Leer flujo en tiempo real desde Kafka y registrar vista temporal
    df_kafka = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "latest")
        .load()
    )
    df_kafka.createOrReplaceTempView("kafka_raw")

    # 3. Resolver parseo, filtro, LEFT JOIN y metricas integramente en Spark SQL
    consulta_enriquecida = """
        WITH eventos_parseados AS (
            SELECT
                from_json(
                    CAST(value AS STRING),
                    'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, retraso_min INT, flota STRING, fecha_envio STRING'
                ) AS data,
                timestamp AS kafka_timestamp
            FROM kafka_raw
        ),
        alertas_filtradas AS (
            SELECT
                data.id_envio,
                data.id_ruta,
                data.temperatura_c,
                data.retraso_min,
                kafka_timestamp
            FROM eventos_parseados
            WHERE data.temperatura_c > 8.0
        )
        SELECT
            a.id_envio,
            a.id_ruta,
            c.zona,
            a.temperatura_c,
            c.temp_media_c,
            ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
            CASE
                WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
                ELSE 'ALTA'
            END AS nivel_alerta,
            a.kafka_timestamp
        FROM alertas_filtradas a
        LEFT JOIN catalogo_rutas c
            ON a.id_ruta = c.id_ruta
    """

    df_resultado = spark.sql(consulta_enriquecida)

    # 4. Persistir en HDFS en formato Parquet con checkpoint
    query = (
        df_resultado.writeStream
        .outputMode("append")
        .format("parquet")
        .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
        .option("checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/")
        .start()
    )

    # 5. Esperar a que inicialice el primer micro-batch e imprimir el Plan Fisico real
    time.sleep(5)
    print("\n================ PLAN FISICO DE CATALYST (STREAMING QUERY) ================")
    query.explain(True)
    print("===========================================================================\n")

    query.awaitTermination()


if __name__ == "__main__":
    main()