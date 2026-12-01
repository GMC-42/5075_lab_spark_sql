# Laboratorio de Spark SQL

## Fase 0 · Preparación del entorno e ingesta en HDFS

Desde la terminal integrada de Visual Studio Code, en la carpeta: `5075-lab-spark-sql-celano-gabriela`, dentro de `bigdata-lab`.

```powershell
 docker compose up -d
```

En `http://localhost:8080` se comprobó que Spark Master estaba activo y tenía un worker en estado `ALIVE`.

### Preparación de los directorios

Creación el directorio de entrada para los datos en bruto en HDFS:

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
