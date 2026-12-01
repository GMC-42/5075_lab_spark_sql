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