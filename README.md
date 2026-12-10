# Misión de Refuerzo: Cuarentena de Datos, Enriquecimiento Stream-Static y Optimización en Spark SQL

**Módulo Profesional:** 5075 — Sistemas de Big Data (Curso de Especialización en IA y Big Data)  
**Rama de trabajo:** `refuerzo-spark-sql`
---
## Hemos sustituido el README.md por REFUERZO.md.
### Trabajo realizado por: Gonzalo Frutos y Daniel Jiménez.
---

## 1. Integridad y Capa de Cuarentena en Batch (Evidencia E1)

Para evitar el descarte silencioso de anomalías de telemetría y garantizar la trazabilidad forense, se ha desarrollado el script declarativo [`sql/auditoria_calidad.sql`](sql/auditoria_calidad.sql) sobre `/datos/raw/telemetria_envios.csv` [1]:

* **Aislamiento en Parquet:** Los registros con `temperatura_c IS NULL` o `retraso_min < 0` se persisten en `hdfs://namenode:9000/datos/cuarentena/batch_rechazados/` etiquetados con la columna calculada `motivo_rechazo` (`TEMP_NULA`, `RETRASO_NEGATIVO` o `MULTIPLE`).
* **KPI de integridad:** Sobre un total de **500** registros leídos, **450** son válidos y **50** han sido derivados a cuarentena, obteniendo un **90.00 %** de integridad.

![Archivos Parquet en cuarentena HDFS](docs/evidencias/evidencia_E1a_hdfs_cuarentena.png)

![Cálculo de KPI de integridad en Spark SQL](docs/evidencias/evidencia_E1b_kpi_integridad.png)

---

## 2. Enriquecimiento Stream-Static en Tiempo Real (Evidencia E2)

En [`src/streaming_enriquecido_sql.py`](src/streaming_enriquecido_sql.py) se ha implementado el patrón híbrido (`createOrReplaceTempView` + `spark.sql()`) para cruzar en tiempo real el flujo de Kafka (`telemetria-sensores`) con la tabla estática en Parquet (`catalogo_rutas`) [4]:

* **Lógica íntegra en SQL:** Se parsea el JSON con `from_json`, se filtran alertas (`temperatura_c > 8.0`), se ejecuta un `LEFT JOIN` por `id_ruta`, se calcula `desviacion_c` y se clasifica la severidad (`CRITICA` si `temperatura_c >= 12.0`, `ALTA` en caso contrario).
* **Validación de resiliencia (`LEFT JOIN`):** Tras emitir 5 eventos de prueba, el sistema descartó el envío normal (`ENV-203`, `4.2 °C`), clasificó dos alertas como `CRITICA` (`ENV-202` y `ENV-205`), una como `ALTA` (`ENV-201`) y conservó la alerta de ruta no catalogada (`ENV-204`, `RUTA-INEXISTENTE-99`) con valores `NULL` en `zona` y `desviacion_c`.

![Productor de eventos en Kafka](docs/evidencias/evidencia_E2a_productor_eventos.png)

![Consulta de alertas enriquecidas en HDFS](docs/evidencias/evidencia_E2b_tabla_enriquecida.png)

---

## 3. Auditoría de Optimización en Catalyst y Spark Web UI (Evidencia E3)

1. **¿Ha aplicado Catalyst un `BroadcastHashJoin` automáticamente sobre `catalogo_rutas`? ¿Por qué es preferible frente a un `SortMergeJoin` en streaming?**  
   **Sí.** En el plan físico (`query.explain(True)`) se confirma que el optimizador Catalyst inserta un `BroadcastExchange` sobre `catalogo_rutas` y resuelve el cruce mediante **`BroadcastHashJoin`** al detectar que la tabla estática es inferior al umbral `spark.sql.autoBroadcastJoinThreshold` (10 MB por defecto) [2]. En un entorno de Structured Streaming, `BroadcastHashJoin` es muy superior a `SortMergeJoin` porque evita redistribuir por red (*shuffle*) y ordenar el flujo continuo de Kafka en cada micro-lote: la tabla de dimensiones se envía una sola vez a la memoria RAM de los ejecutores y cada partición del stream realiza búsquedas locales en tabla hash sin tráfico de red ni gestión de estado de *shuffle*.

2. **Comparativa de Shuffle Read/Write y Stages frente a la práctica anterior:**  
   En la práctica base (sin cruces), cada micro-lote se resolvía en 1 único *Stage* con **0.0 B** de *Shuffle Read/Write*. En esta ampliación, pese a incorporar un `LEFT JOIN` entre el stream y el catálogo histórico, la pestaña *Stages* de la Spark Web UI mantiene **0.0 B de Shuffle Read/Write** en los micro-lotes (añadiendo únicamente el *Stage* inicial de difusión del broadcast) [3], demostrando que el enriquecimiento no penaliza la latencia ni el ancho de banda del clúster.

![Plan físico de Catalyst con BroadcastHashJoin](docs/evidencias/evidencia_E3a_catalyst_plan.png)

![Métricas de Stages y Shuffle en Spark Web UI](docs/evidencias/evidencia_E3b_webui_stages.png)

---

## Referencias

[1] España, "Real Decreto 279/2021, de 20 de abril, por el que se establece el Curso de especialización en Inteligencia Artificial y Big Data y se fijan los aspectos básicos del currículo," *Boletín Oficial del Estado*, núm. 107, pp. 53463-53495, 5 mayo 2021. Disponible: https://www.boe.es/eli/es/rd/2021/04/20/279

[2] Apache Software Foundation, "Spark SQL, DataFrames and Datasets Guide - Performance Tuning," *Apache Spark Documentation*, 2026. Disponible: https://spark.apache.org/docs/latest/sql-performance-tuning.html

[3] Apache Software Foundation, "Web UI Monitoring and Instrumentation," *Apache Spark Documentation*, 2026. Disponible: https://spark.apache.org/docs/latest/web-ui.html

[4] Apache Software Foundation, "Structured Streaming Programming Guide - Stream-static Joins," *Apache Spark Documentation*, 2026. Disponible: https://spark.apache.org/docs/latest/streaming/index.html