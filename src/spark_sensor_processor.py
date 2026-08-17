# =====================================================================
# PROCESADOR EN TIEMPO REAL CON PYSPARK 
# =====================================================================

import os
import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType

# 1. CONFIGURACIÓN DE VARIABLES
KAFKA_SERVER = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
TOPIC_NAME = os.getenv('KAFKA_TOPIC', 'urban_sensors')
CHECKPOINT_LOC = os.getenv('SPARK_CHECKPOINT_LOCATION', '/tmp/spark-checkpoints')

# Detección de versiones
spark_version = pyspark.__version__
scala_version = "2.13" if spark_version >= "3.5" else "2.12"

# 2. CREACIÓN DE SESIÓN EN SPARK
spark = SparkSession.builder \
    .appName("UrbanSensorStreaming") \
    .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_{scala_version}:{spark_version}") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

# 3. ESQUEMA ESTRICTO
sensor_schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperature", DoubleType(), True),
    StructField("humidity", DoubleType(), True),
    StructField("air_quality_index", IntegerType(), True),
    StructField("timestamp", StringType(), True)
])

# 4. LECTURA DESDE KAFKA
raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_SERVER) \
    .option("subscribe", TOPIC_NAME) \
    .option("startingOffsets", "latest") \
    .load()

# 5. DESERIALIZACIÓN Y LIMPIEZA
parsed_stream = raw_stream \
    .selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), sensor_schema).alias("data")) \
    .select("data.*") \
    .filter(col("sensor_id").isNotNull()) \
    .withColumn("event_time", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))

# 6. AGREGACIÓN EN VENTANAS DE TIEMPO
# (Podés cambiar "10 seconds" por "1 minute" según lo solicitado en el trabajo)
aggregated_metrics = parsed_stream \
    .groupBy(
        window(col("event_time"), "10 seconds"),
        col("sensor_id")
    ) \
    .agg(
        avg("temperature").alias("avg_temperature"),
        avg("air_quality_index").alias("avg_air_quality")
    )

# 7. EMISIÓN DE RESULTADOS
query = aggregated_metrics.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("checkpointLocation", CHECKPOINT_LOC) \
    .option("truncate", "false") \
    .start()

query.awaitTermination()