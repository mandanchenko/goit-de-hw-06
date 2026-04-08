from pyspark.sql import SparkSession, functions as f
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType
from configs import kafka_config

# 1. Ініціалізація Spark з конектором Kafka
spark = SparkSession.builder \
    .appName("SensorStreamingAnalysis") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
    .getOrCreate()

# 2. Схема вхідних даних
schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("timestamp", DoubleType())
])

# 3. Читання потоку з Kafka
raw_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("subscribe", "mandanchenko_hw6_building_sensors") \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";') \
    .load()

# 4. Парсинг JSON та підготовка TimeStamp
json_df = raw_df.selectExpr("CAST(value AS STRING)") \
    .select(f.from_json(f.col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", f.col("timestamp").cast(TimestampType()))

# 5. Агрегація: Sliding Window (1 хв), Slide (30 сек), Watermark (10 сек)
aggregated_df = json_df \
    .withWatermark("timestamp", "10 seconds") \
    .groupBy(f.window(f.col("timestamp"), "1 minute", "30 seconds")) \
    .agg(
        f.avg("temperature").alias("t_avg"),
        f.avg("humidity").alias("h_avg")
    )

# 6. Зчитування умов алертів з CSV
alerts_conditions = spark.read.csv("alerts_conditions.csv", header=True, inferSchema=True)

# 7. Cross Join та фільтрація за логікою -999
alerts_df = aggregated_df.crossJoin(alerts_conditions) \
    .filter(
        ((f.col("temperature_min") != -999) & (f.col("t_avg") < f.col("temperature_min"))) |
        ((f.col("temperature_max") != -999) & (f.col("t_avg") > f.col("temperature_max"))) |
        ((f.col("humidity_min") != -999) & (f.col("h_avg") < f.col("humidity_min"))) |
        ((f.col("humidity_max") != -999) & (f.col("h_avg") > f.col("humidity_max")))
    )

# 8. Формування JSON для вихідного топіка
final_output = alerts_df.select(f.to_json(f.struct(
    f.col("window"), f.col("t_avg"), f.col("h_avg"), f.col("code"), f.col("message"), f.current_timestamp().alias("timestamp")
)).alias("value"))

# 9. Запис результату в новий Kafka-топік
query = final_output.writeStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", kafka_config['bootstrap_servers'][0]) \
    .option("topic", "mandanchenko_hw6_alerts_output") \
    .option("kafka.security.protocol", "SASL_PLAINTEXT") \
    .option("kafka.sasl.mechanism", "PLAIN") \
    .option("kafka.sasl.jaas.config", f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{kafka_config["username"]}" password="{kafka_config["password"]}";') \
    .option("checkpointLocation", "checkpoints/alerts_hw6") \
    .start()

query.awaitTermination()