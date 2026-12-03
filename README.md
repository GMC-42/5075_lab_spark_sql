# Laboratorio de Spark SQL

## Fase 0 · Preparación del entorno e ingesta en HDFS

Desde la terminal integrada de Visual Studio Code, en la carpeta: `5075-lab-spark-sql-celano-gabriela`, dentro de `bigdata-lab`.

```powershell
 docker compose up -d
```

En `http://localhost:8080` se comprobó que Spark Master estaba activo y tenía un worker en estado `ALIVE`.

### Preparación de los directorios

Creación del directorio de entrada para los datos en bruto en HDFS:

```powershell
docker exec namenode hdfs dfs -mkdir -p /datos/raw
```

Para verificar la creación de los directorios:
```powershell
docker exec namenode hdfs dfs -ls
```

```powershell
docker exec namenode hdfs dfs -ls /datos/
docker exec namenode hdfs dfs -ls /checkpoints/
```

Los listados confirmaron que la estructura solicitada estaba creada:

| Ruta en HDFS | Uso previsto |
| --- | --- |
| `/datos/raw/` | Datos de origen, capa Bronce |
| `/datos/curated/` | Datos procesados, capas Plata y Oro |
| `/datos/alertas_termicas/` | Salida del procesamiento en streaming |
| `/checkpoints/alertas_termicas/` | Punto de control de la consulta de streaming |

### Subida del CSV a HDFS

Con `telemetria_envios.csv` en la raíz de la carpeta del laboratorio, copié el archivo de Windows al contenedor `namenode` y, desde allí, lo subí a HDFS:

```powershell
docker cp .\telemetria_envios.csv namenode:/tmp/telemetria_envios.csv
docker exec namenode hdfs dfs -put /tmp/telemetria_envios.csv hdfs://namenode:9000/datos/raw/
```

Verifiqué la subida en la interfaz web de Hadoop (`http://localhost:50070`). Al abrir `/datos/raw/` en **Browse Directory**, apareció `telemetria_envios.csv`.

## Fase 1 · Procesamiento batch con Spark SQL

### Registro de la vista temporal

Creación de `sql/etl_logistica.sql` en Visual Studio Code. El script registra la vista temporal `telemetria_raw` sobre el CSV de HDFS en `hdfs://namenode:9000/datos/raw/telemetria_envios.csv`.

La opción `header 'true'` usa la primera fila como cabecera e `inferSchema 'true'` permite que Spark deduzca los tipos de las columnas. El script incluye un `SELECT` con `LIMIT 5` para comprobar la lectura antes de aplicar la limpieza y la agregación.

Copia y ejecución del script desde la terminal integrada de Visual Studio Code, en la carpeta `5075-lab-spark-sql-celano-gabriela`:

```powershell
docker cp .\sql\etl_logistica.sql spark-master:/tmp/etl_logistica.sql
docker exec spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /tmp/etl_logistica.sql
```

La consulta `SELECT * FROM telemetria_raw LIMIT 5` devolvió cinco filas del CSV almacenado en HDFS.

### Generación y verificación del resumen de rutas

Tras completar `sql/etl_logistica.sql`, se repitieron los comandos anteriores de copia y ejecución. El script excluyó los registros sin temperatura y con retraso negativo, agrupó los envíos por ruta y zona y guardó `resumen_rutas` en formato Parquet. La consulta de comprobación devolvió diez filas ordenadas por retraso medio descendente.

Verificación de las particiones en HDFS:

```powershell
docker exec namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

El listado confirmó que las cinco particiones (`Centro`, `Este`, `Norte`, `Oeste` y `Sur`) contenían archivos `.snappy.parquet`.

En `EXPLAIN EXTENDED`, `PushedFilters` mostró los filtros trasladados al lector CSV y `ReadSchema` confirmó que Spark solicitó solo las cinco columnas necesarias para la agregación.

## Fase 2 · Streaming desde Kafka con Spark SQL

Comandos ejecutados desde la terminal integrada de Visual Studio Code, en la carpeta `5075-lab-spark-sql-celano-gabriela`.

### Creación del topic y ejecución del script

```powershell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
docker cp .\src\streaming_alertas_sql.py spark-master:/tmp/streaming_alertas_sql.py
docker exec -it spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.jars.ivy=/tmp/ivy-alertas --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /tmp/streaming_alertas_sql.py
```

El primer arranque falló al intentar escribir en `/home/spark/.ivy2/cache`. Se corrigió indicando `/tmp/ivy-alertas` como caché de dependencias. El checkpoint del streaming se guardó en `/checkpoints/alertas_termicas/` en HDFS.

### Envío de mensajes y comprobación del filtro

Con el streaming activo en la primera terminal, se abrió el productor en una segunda terminal y se enviaron seis mensajes JSON con temperaturas de prueba, incluido el límite de `8.0 °C`:

```powershell
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores
```

Se consultaron los Parquet para comprobar qué alertas se habían guardado:

```powershell
docker exec spark-master /opt/spark/bin/spark-sql --master 'local[1]' -e 'SELECT id_envio, temperatura_c FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio'
```

El consumidor de Kafka permitió detectar que `PRUEBA-06` había quedado truncado:

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores --from-beginning --max-messages 6 --timeout-ms 10000
```

Tras reenviar el JSON completo y repetir la consulta, se obtuvieron las tres alertas esperadas: `PRUEBA-04`, `PRUEBA-05` y `PRUEBA-06`.

### Prueba de resiliencia

Se detuvo `spark-submit` con **Ctrl + C**, dejando Kafka y HDFS activos. En el primer intento de reinicio, Spark recuperó los dos mensajes pendientes, pero `PRUEBA-08` quedó fuera de la salida porque su JSON estaba incompleto. El mensaje se comprobó directamente en la partición `0`:

```powershell
docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores --partition 0 --offset 8 --max-messages 1 --timeout-ms 10000
```

Se repitió la prueba con Spark detenido, enviando dos mensajes completos mediante la entrada estándar del productor:

```powershell
@'
{"id_envio":"PRUEBA-09","id_ruta":"RUTA-N01","temperatura_c":9.6,"marca_tiempo":"2026-12-03T19:18:00"}
{"id_envio":"PRUEBA-10","id_ruta":"RUTA-S01","temperatura_c":11.5,"marca_tiempo":"2026-12-03T19:18:01"}
'@ | docker exec -i kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores

docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic telemetria-sensores --partition 0 --offset 9 --max-messages 2 --timeout-ms 10000
```

Se relanzó el mismo `spark-submit` con el checkpoint existente. Spark retomó el offset `9`, leyó dos mensajes y avanzó al `11`. Para verificar el resultado y el checkpoint se ejecutaron:

```powershell
docker exec spark-master /opt/spark/bin/spark-sql --master 'local[1]' -e 'SELECT id_envio, COUNT(*) AS apariciones FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` GROUP BY id_envio ORDER BY id_envio'
docker exec namenode hdfs dfs -ls -R /datos/alertas_termicas/ /checkpoints/alertas_termicas/
```

La consulta mostró seis alertas, cuatro anteriores y dos recuperadas tras el reinicio, con una sola fila por identificador. El listado de HDFS mostró los archivos Parquet y las entradas `offsets/5` y `commits/5`.

### Acceso a la interfaz de la aplicación

El enlace de Spark Master apuntaba a `spark-master:4040`, un nombre interno de Docker. Para abrir la interfaz desde Windows se identificó la red y se publicó temporalmente el puerto mediante un contenedor auxiliar:

```powershell
docker inspect --format '{{range $nombre, $red := .NetworkSettings.Networks}}{{$nombre}}{{end}}' spark-master
docker run --rm --name spark-ui-e5 --network bigdata-lab_bigdata-net -p 127.0.0.1:4040:4040 alpine/socat TCP-LISTEN:4040,fork,reuseaddr TCP:spark-master:4040
```

En `http://localhost:4040/jobs/` se abrió el Job 0 de `AlertasTermicas` y se verificó que terminó correctamente en una etapa.



