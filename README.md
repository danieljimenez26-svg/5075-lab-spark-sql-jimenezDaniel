# Práctica 5075: Procesamiento Batch y Streaming con Spark SQL, HDFS y Kafka

**Alumno:** Daniel Jiménez  
**Curso:** Especialización en Inteligencia Artificial y Big Data  

---

## ¿En qué consiste este proyecto?

En esta práctica he montado un entorno Big Data usando **Docker Compose** para procesar datos de envíos logísticos de dos formas distintas pero conectadas:

1. **Procesamiento por lotes (Batch):** Partiendo de un archivo CSV histórico (`telemetria_envios.csv`) guardado en HDFS, he usado **Spark SQL** para filtrar los envíos entregados, calcular medias de tiempo y temperatura por ruta y zona, y guardar el resultado en formato **Parquet** dividido en carpetas según la zona.
2. **Procesamiento en tiempo real (Streaming):** Usando **Apache Kafka** y **PySpark Structured Streaming**, he creado un sistema que lee mensajes de sensores en tiempo real, filtra mediante SQL los envíos que superan los `8.0 °C` (rotura de cadena de frío) y guarda esas alertas en HDFS sin perder ningún dato aunque se detenga el programa.

---

## Estructura de carpetas

```text
5075-lab-spark-sql-jimenezDaniel/
├── docker-compose.yml              # Contenedores de HDFS, Spark y Kafka
├── hadoop.env                      # Configuración de Hadoop/HDFS
├── sql/
│   └── etl_logistica.sql           # Consulta Spark SQL para el proceso Batch
├── src/
│   └── streaming_alertas_sql.py    # Script Python con Spark Streaming y SQL
├── lab-data/
│   └── telemetria_envios.csv       # Datos iniciales en CSV
├── docs/
│   ├── informe_evidencias.pdf      # Documento con las capturas y explicaciones
│   └── img/                        # Capturas de pantalla de la práctica
└── README.md                       # Este archivo
```

---

## Requisitos previos

* Tener instalado **Docker Desktop** (o Docker Engine) y **Docker Compose**.
* Contar con al menos **6 GB de RAM** disponibles para levantar a la vez HDFS, Spark y Kafka.

---

## Cómo ponerlo en marcha paso a paso

### 1. Arrancar los contenedores
Desde la carpeta raíz del proyecto en la terminal:

```bash
docker compose up -d
```

### 2. Crear las carpetas en HDFS y subir el CSV

```bash
docker exec -it namenode hdfs dfs -mkdir -p /datos/raw /datos/curated /datos/alertas_termicas /checkpoints/alertas_termicas
docker exec -it namenode hdfs dfs -put -f /lab-data/telemetria_envios.csv /datos/raw/
```

### 3. Ejecutar la parte Batch (SQL)
Lanzamos el script SQL en Spark para limpiar los datos y guardar la tabla particionada:

```bash
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -f /lab-data/sql/etl_logistica.sql
```

Para comprobar que se han creado las carpetas por zona en HDFS:

```bash
docker exec -it namenode hdfs dfs -ls -R /datos/curated/resumen_rutas/
```

### 4. Preparar Kafka y arrancar el Streaming
Primero creamos el *topic* donde llegarán los datos de los sensores:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-topics.sh --create --topic telemetria-sensores --bootstrap-server kafka:29092 --partitions 1 --replication-factor 1
```

Después lanzamos el script de Python que se queda escuchando en tiempo real:

```bash
docker exec -it spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  /lab-data/src/streaming_alertas_sql.py
```

### 5. Enviar mensajes de prueba desde Kafka
En otra terminal abrimos el productor de consola de Kafka:

```bash
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --topic telemetria-sensores --bootstrap-server kafka:29092
```

Y pegamos eventos en formato JSON como este:

```json
{"id_envio": "ENV-9002", "id_ruta": "RUTA-N01", "temperatura_c": 9.5, "marca_tiempo": "2026-12-01 10:00:05"}
```

### 6. Ver las alertas guardadas en HDFS

```bash
docker exec -it spark-master /opt/spark/bin/spark-sql --master spark://spark-master:7077 -e 'SELECT * FROM parquet.`hdfs://namenode:9000/datos/alertas_termicas/` ORDER BY id_envio;'
```

---

## Enlaces útiles y apagado

* **Interfaz web de Spark (mientras corre un job):** `http://localhost:4040`
* **Interfaz del clúster Spark Master:** `http://localhost:8080`
* **Interfaz web de HDFS:** `http://localhost:9870`

Para detener los contenedores sin borrar los volúmenes ni los datos guardados:

```bash
docker compose down
```

*(Nota: si se ejecuta `docker compose down -v`, se eliminarán también los datos guardados en HDFS y Kafka).*