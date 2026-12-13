from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("AlertasTermicas").getOrCreate()

# Lectura continua del topic desde la red de Docker.
kafka_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:29092")
    .option("subscribe", "telemetria-sensores")
    .load()
)

# Registro del flujo para consultarlo desde Spark SQL.
kafka_raw.createOrReplaceTempView("kafka_raw")

# Cargar el resumen histórico de rutas desde HDFS.
catalogo_rutas = spark.read.parquet(
    "hdfs://namenode:9000/datos/curated/resumen_rutas/"
)
catalogo_rutas.createOrReplaceTempView("catalogo_rutas")

# Paso 2:
# Convertir el JSON de Kafka en columnas y conservar las alertas por encima de 8 °C.
# Cruzar cada alerta con el histórico para calcular cuánto se desvía de la media.
# Usa LEFT JOIN para conservar también las alertas de rutas desconocidas.

alertas = spark.sql("""
    WITH mensajes AS (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS evento
        FROM kafka_raw
    ),
    alertas_filtradas AS (
        SELECT evento.*
        FROM mensajes
        WHERE evento.temperatura_c > 8.0
    )
    SELECT
        a.id_envio,
        a.id_ruta,
        a.temperatura_c,
        a.marca_tiempo,
        c.zona,
        ROUND(a.temperatura_c - c.temp_media_c, 2) AS desviacion_c,
        CASE
            WHEN a.temperatura_c >= 12.0 THEN 'CRITICA'
            ELSE 'ALTA'
        END AS nivel_alerta
    FROM alertas_filtradas AS a
    LEFT JOIN catalogo_rutas AS c
        ON a.id_ruta = c.id_ruta
""")

# Mostrar el plan extendido del JOIN antes de iniciar el streaming.
alertas.explain(True)

 # Escritura de las alertas en HDFS y registro del progreso de lectura.
consulta = (
    alertas.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_enriquecidas/")
    .option(
        "checkpointLocation",
        "hdfs://namenode:9000/checkpoints/alertas_enriquecidas/",
    )
    .trigger(processingTime="10 seconds")
    .start()
)

# Mantiene el proceso activo mientras se reciben mensajes de Kafka.
consulta.awaitTermination()