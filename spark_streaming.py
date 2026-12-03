import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window, avg, max as spark_max
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

KAFKA = os.environ["KAFKA_BOOTSTRAP"]
BUCKET = os.environ["PROJECT_BUCKET"]
HDFS_URI = "hdfs://ip-172-31-18-75.ec2.internal:8020"

spark = (
    SparkSession.builder
    .appName("SmartHotelRealTime")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("room_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("noise_db", DoubleType(), True),
    StructField("power_kwh", DoubleType(), True),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA)
    .option("subscribe", "iot-sensors")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed = (
    raw.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), schema).alias("d"))
    .select("d.*")
    .filter(col("room_id").isNotNull())
    .filter(col("timestamp").isNotNull())
)

hdfs_query = (
    parsed.writeStream
    .format("parquet")
    .option("path", f"{HDFS_URI}/user/bigdata/iot_raw")
    .option("checkpointLocation", f"{HDFS_URI}/user/bigdata/checkpoints/hdfs")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)

s3_raw_query = (
    parsed.writeStream
    .format("parquet")
    .option("path", f"s3://{BUCKET}/raw/")
    .option("checkpointLocation", f"s3://{BUCKET}/checkpoints/s3_raw/")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)

alerts = (
    parsed.withWatermark("timestamp", "1 minute")
    .groupBy(window(col("timestamp"), "30 seconds"), col("room_id"))
    .agg(
        avg("noise_db").alias("avg_noise"),
        spark_max("noise_db").alias("max_noise"),
        avg("power_kwh").alias("avg_power")
    )
    .filter(col("max_noise") > 65.0)
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        col("room_id"),
        col("avg_noise"),
        col("max_noise"),
        col("avg_power")
    )
)

alert_query = (
    alerts.writeStream
    .format("json")
    .option("path", f"s3://{BUCKET}/alerts/")
    .option("checkpointLocation", f"s3://{BUCKET}/checkpoints/alerts/")
    .outputMode("append")
    .trigger(processingTime="5 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
