# Refuerzo de Spark SQL

## E1 · Cuarentena e integridad

El script [auditoria_calidad.sql](sql/auditoria_calidad.sql) lee el CSV original y guarda en Parquet los registros con temperatura nula o retraso negativo. El `CASE WHEN` comprueba primero si se dan ambos defectos (`MULTIPLE`) y después asigna `TEMP_NULA` o `RETRASO_NEGATIVO`.

La consulta contabilizó **500 registros leídos, 450 válidos y 50 en cuarentena**. El porcentaje de integridad fue **90.00 %**, calculado como 450 entre 500 y redondeado a dos decimales.

<img src="docs/img2/e1-kpi-integridad.png" alt="KPI de integridad con encabezados" width="520">

*Figura 1. Resultado de la consulta de calidad.*

<img src="docs/img2/e1-parquet-cuarentena.png" alt="Listado del Parquet de cuarentena en HDFS" width="650">

*Figura 2. Archivo Parquet en el directorio de cuarentena.*

## E2 · Alertas enriquecidas

El script [streaming_enriquecido_sql.py](src/streaming_enriquecido_sql.py) lee el topic `telemetria-sensores` [1] y registra el flujo y el catálogo Parquet como vistas temporales [2]. En `spark.sql()`, `from_json` interpreta los mensajes, el filtro conserva las temperaturas superiores a 8.0 °C y un `LEFT JOIN` por `id_ruta` añade la zona y permite calcular la desviación respecto a la media histórica. Una temperatura de 12.0 °C o más se clasifica como `CRITICA`.

Se guardaron **tres alertas de cinco eventos** en `/datos/alertas_enriquecidas/`, con un checkpoint independiente en HDFS. `REF-04` confirmó el umbral de 12.0 °C y `REF-05` se conservó como `CRITICA`, con zona y desviación en `NULL` porque la ruta no figuraba en el catálogo.

<img src="docs/img2/e2-alertas-enriquecidas.png" alt="Tres alertas enriquecidas con zona, desviación y nivel" width="520">

*Figura 3. Consulta de las alertas guardadas en Parquet.*

## E3 · Auditoría del join y del shuffle

**¿Catalyst aplicó un broadcast automáticamente?** Sí. En el plan físico del microlote 1 apareció `BroadcastHashJoin LeftOuter BuildRight` sin añadir un *hint*. Spark distribuyó el catálogo de 13 filas y construyó con él la tabla hash del lado derecho. Así, los ejecutores pudieron buscar coincidencias por `id_ruta` sin redistribuir y ordenar ambos lados del cruce, operaciones que suele requerir un `SortMergeJoin`.

<img src="docs/img2/e3-plan-fisico-broadcast.png" alt="Plan físico con BroadcastHashJoin LeftOuter BuildRight" width="660">

*Figura 4. Plan físico del microlote 1.*

**¿Cómo cambiaron las etapas y el shuffle?**

| Ejecución | Etapas completadas | Shuffle Write | Shuffle Read |
| --- | ---: | ---: | ---: |
| Práctica anterior, agregación batch | 2 | 1.402 bytes | 1.402 bytes |
| Refuerzo, microlote 1 | 2 | Sin volumen registrado | Sin volumen registrado |

En la práctica anterior, la etapa 2 escribió 13 registros y la etapa 4 leyó esos mismos 13. En el refuerzo, las columnas de shuffle quedaron vacías en las dos etapas. Se mantuvo el número de etapas y cambió cómo se intercambiaron los datos. Los 4.0 MiB de `BroadcastExchange` corresponden al broadcast del catálogo.

Capturas de la comparación: práctica anterior ([escritura](docs/img2/e5-job2-timeline-shuffle-write.png) y [lectura](docs/img/e5-summary-metrics-shuffle-read.png)) y refuerzo ([Job 3](docs/img2/e3-job3-shuffle.png) y [Job 4](docs/img2/e3-job4-shuffle.png)).

## Referencias

[1] Apache Software Foundation, “Structured Streaming + Kafka Integration Guide,” *Apache Spark 3.5.6 Documentation*. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html

[2] Apache Software Foundation, “Structured Streaming Programming Guide,” *Apache Spark 3.5.6 Documentation*. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html
