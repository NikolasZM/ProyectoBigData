import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum, avg, count, max as spark_max

BUCKET = os.environ["PROJECT_BUCKET"]
HDFS_URI = "hdfs://ip-172-31-18-75.ec2.internal:8020"

spark = (
    SparkSession.builder
    .appName("SmartHotelBatchAnalytics")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

print("Leyendo histórico Parquet desde HDFS...")
df = spark.read.parquet(f"{HDFS_URI}/user/bigdata/iot_raw")

report = (
    df.groupBy("room_id")
    .agg(
        count("*").alias("total_lecturas"),
        avg("temperature_c").alias("temp_promedio"),
        spark_max("noise_db").alias("pico_maximo_ruido"),
        spark_sum("power_kwh").alias("consumo_total_kwh")
    )
    .withColumn("costo_estimado_usd", col("consumo_total_kwh") * 0.18)
)

report.orderBy(col("consumo_total_kwh").desc()).show(30, truncate=False)

output = f"s3://{BUCKET}/batch_report/"
(
    report.coalesce(1).write
    .mode("overwrite")
    .option("header", "true")
    .csv(output)
)
print(f"Reporte guardado en {output}")
spark.stop()
