# Refuerzo de Spark SQL

**Gabriela Maria Celano Diaz y Antonio César Gavira Piñero**

En clase ampliamos el análisis de la cadena de frío para conservar los registros rechazados y comparar cada alerta con el histórico de su ruta. Las evidencias E1 y E2 documentan esa sesión. Para E3 usamos las capturas del microlote que reprodujimos con Spark 3.5.3.

## E1 · Cuarentena e integridad

De los 500 registros analizados, 450 fueron válidos y 50 quedaron en cuarentena, obteniendo un **KPI de integridad del 90,00 %**. Con [auditoria_calidad.sql](sql/auditoria_calidad.sql) guardamos en Parquet las filas con temperatura nula o retraso negativo y registramos el motivo de cada rechazo.

En el `CASE WHEN` evaluamos primero si coincidían ambos defectos. Así, la columna `motivo_rechazo` distingue los casos `MULTIPLE` de los que presentan solo `TEMP_NULA` o `RETRASO_NEGATIVO`.

De esta forma, conservamos los registros defectuosos para su posterior auditoría sin incorporarlos al conjunto de datos válidos.

<a href="docs/img_refuerzo/e1-kpi-integridad.png"><img src="docs/img_refuerzo/e1-kpi-integridad.png" alt="Consulta de integridad en Spark SQL. De 500 registros, 450 son válidos y 50 quedan en cuarentena." width="490"></a>

<a href="docs/img_refuerzo/e1-parquet-cuarentena.png"><img src="docs/img_refuerzo/e1-parquet-cuarentena.png" alt="Listado de HDFS con el archivo Parquet y el marcador _SUCCESS en /datos/cuarentena/batch_rechazados/." width="640"></a>

_Figuras 1 y 2. Indicadores de calidad y archivo de cuarentena en HDFS._

## E2 · Alertas enriquecidas con el histórico de rutas

Tres de los cinco eventos superaron los 8 °C. En [streaming_enriquecido_sql.py](src/streaming_enriquecido_sql.py) leímos el _topic_ de Kafka `telemetria-sensores` [1] y registramos el flujo y el catálogo Parquet como vistas temporales `kafka_raw` y `catalogo_rutas`.

En `spark.sql()` interpretamos los mensajes con `from_json` y realizamos un cruce Stream-Static mediante `LEFT JOIN` por `id_ruta`, calculando la desviación térmica y la severidad de cada alerta [2].

Guardamos las alertas en modo `append` en `/datos/alertas_enriquecidas/`, con un _checkpoint_ independiente en `/checkpoints/alertas_enriquecidas/` para conservar el progreso del streaming.

<a href="docs/img_refuerzo/e2-alertas-enriquecidas.png"><img src="docs/img_refuerzo/e2-alertas-enriquecidas.png" alt="Consulta de las tres alertas con su zona, desviación térmica y nivel de alerta." width="460"></a>

_Figura 3. Alertas leídas del Parquet tras aplicar el LEFT JOIN._

En `REF-03`, la temperatura superó la media de su ruta en 3,81 °C. `REF-04` confirmó que el nivel `CRITICA` incluye los 12 °C exactos. El `LEFT JOIN` conservó la alerta crítica `REF-05` aunque su ruta no figuraba en el catálogo. Por eso su zona y su desviación quedaron en `NULL`.

También comprobamos que el evento de 8,0 °C quedó excluido, ya que el filtro exige una temperatura estrictamente superior a 8 °C.

## E3 · Auditoría del cruce y del _shuffle_

**¿Qué estrategia eligió Catalyst y por qué era adecuada?**

Catalyst eligió `BroadcastHashJoin LeftOuter BuildRight` automáticamente, sin utilizar ningún _hint_. El script incorpora `alertas.explain(True)` antes de iniciar el streaming, como equivalente de `EXPLAIN EXTENDED`. El plan físico efectivo del microlote lo comprobamos en **SQL / DataFrame** de Spark Web UI, en la consulta 3, microlote 1 [3].

<a href="docs/img_refuerzo/e3_plan_fisico_bradcast.png"><img src="docs/img_refuerzo/e3_plan_fisico_bradcast.png" alt="Plan físico con MicroBatchScan, BroadcastExchange y BroadcastHashJoin LeftOuter BuildRight sobre id_ruta." width="540"></a>

_Figura 4. Plan físico del microlote. Diagrama de [lectura y filtrado](docs/img_refuerzo/e3_broadcast_join_p1.png) y [distribución del catálogo y cruce](docs/img_refuerzo/e3_bradcast_join_p2.png)._

`BuildRight` indica que Spark construyó la tabla hash con las 13 filas del catálogo estático. Al distribuirla entre los ejecutores, Spark pudo buscar las coincidencias por `id_ruta` sin redistribuir y ordenar ambos lados del cruce, operaciones que suele requerir un `SortMergeJoin`.

Esta estrategia resulta adecuada en streaming porque el catálogo es pequeño y permite evitar el coste de redistribución y ordenación del flujo de eventos para realizar el cruce [4].

**¿Cómo cambiaron las etapas y el volumen de _shuffle_?**

| Ejecución                                                                                                                                   | Etapas completadas |          Shuffle Write |           Shuffle Read |
| ------------------------------------------------------------------------------------------------------------------------------------------- | -----------------: | ---------------------: | ---------------------: |
| Agregación anterior · [Job 2](docs/img_refuerzo/e5-job2-timeline-shuffle-write.png) y [Job 3](docs/img/e5-summary-metrics-shuffle-read.png) |                  2 |            1.402 bytes |            1.402 bytes |
| Microlote 1 · [Job 3](docs/img_refuerzo/e3_shuffle_job3.png) y [Job 4](docs/img_refuerzo/e3_shuffle_job4.png)                               |                  2 | Sin volumen registrado | Sin volumen registrado |

En la agregación anterior, el `GROUP BY` redistribuyó 13 registros intermedios por ruta y zona. En el microlote, `BroadcastExchange` distribuyó el catálogo. Su tamaño fue de 4,0 MiB en clase y 2,0 MiB en casa. Esta métrica se contabiliza por separado del _shuffle_.

El número de etapas se mantuvo, pero el microlote no registró volumen de _shuffle_ en las etapas analizadas. Como ambas ejecuciones realizan operaciones diferentes, esta comparación permite comprender las estrategias de intercambio de datos, pero no demostrar una mejora de velocidad.

En conjunto, pudimos mejorar la trazabilidad de los registros rechazados, conservar las alertas de rutas desconocidas y comprender cómo las decisiones de Catalyst afectan al intercambio de datos en el clúster.

<sub>
<strong>Declaración de uso de IA:</strong>
Se han utilizado Gemini y Codex como herramientas de apoyo
para la comprensión de conceptos, la revisión del código y
la mejora de la documentación. Los resultados y las evidencias
han sido comprobados mediante la ejecución del laboratorio.
</sub>

## Referencias

[1] Apache Software Foundation, “Structured Streaming + Kafka Integration Guide”, _Apache Spark 3.5.6 Documentation_. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html. [Consultado: 13 dic. 2026].

[2] Apache Software Foundation, “Structured Streaming Programming Guide”, _Apache Spark 3.5.6 Documentation_. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html. [Consultado: 13 dic. 2026].

[3] Apache Software Foundation, “Web UI”, _Apache Spark 3.5.6 Documentation_. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/web-ui.html. [Consultado: 13 dic. 2026].

[4] Apache Software Foundation, “Performance Tuning”, _Apache Spark 3.5.6 Documentation_. [En línea]. Disponible en: https://spark.apache.org/docs/3.5.6/sql-performance-tuning.html. [Consultado: 13 dic. 2026].
