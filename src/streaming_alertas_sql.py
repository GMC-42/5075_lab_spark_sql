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

# Paso 2:
# Interpretación del mensaje JSON y selección de alertas críticas.
alertas = spark.sql("""
    SELECT
        evento.id_envio,
        evento.id_ruta,
        evento.temperatura_c,
        evento.marca_tiempo
    FROM (
        SELECT from_json(
            CAST(value AS STRING),
            'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
        ) AS evento
        FROM kafka_raw
    ) AS mensajes
    WHERE evento.temperatura_c > 8.0
""")
 #CAST(value AS STRING) convierte el valor de Kafka en texto. 
 # from_json extrae los cuatro campos con los tipos que pide.
 # El filtro conserva solo temperaturas superiores a 8.0 °C,
 # así que 8.0 exactos quedan fuera.

 # Escritura de las alertas en HDFS y registro del progreso de lectura.
consulta = (
    alertas.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
    .option(
        "checkpointLocation",
        "hdfs://namenode:9000/checkpoints/alertas_termicas/",
    )
    .trigger(processingTime="10 seconds")
    .start()
)

# Mantiene el proceso activo mientras se reciben mensajes de Kafka.
consulta.awaitTermination()