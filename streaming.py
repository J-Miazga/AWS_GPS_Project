from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, to_timestamp, expr, avg, current_timestamp
)
from pyspark.sql.types import StructType, StringType, FloatType
import os, uuid
import time, uuid
from pyspark.sql import functions as F

OUT_DIR = "/home/jovyan/work/output"
OUT_FILE = f"{OUT_DIR}/avg_trip_time.csv"
RUN_ID = uuid.uuid4().hex[:8]
CHECKPOINT = f"/home/jovyan/work/checkpoint/avg_trip_time_csv_{int(time.time())}"

spark = SparkSession.builder \
    .appName("KafkaGPSCumulativeCSV") \
    .config("spark.kafka.bootstrap.servers", "kafka:9092") \
    .getOrCreate()

schema = StructType() \
    .add("car_id", StringType()) \
    .add("start_time", StringType()) \
    .add("end_time", StringType()) \
    .add("distance", FloatType())

df = (spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "gps_data")
    .option("startingOffsets", "latest")         
    .option("groupIdPrefix", f"gps_avg_{RUN_ID}") 
    .option("failOnDataLoss", "false")
    .load())

json_df = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("start_time", to_timestamp("start_time")) \
    .withColumn("end_time", to_timestamp("end_time")) \
    .withColumn("trip_duration",
        (expr("unix_timestamp(end_time) - unix_timestamp(start_time)") / 60).cast("double")
    )

agg_df = json_df \
    .groupBy("car_id") \
    .agg(avg("trip_duration").alias("avg_trip_time"))


snapshot_df = agg_df.withColumn("snapshot_time", current_timestamp())

def write_csv(batch_df, batch_id):
    os.makedirs(OUT_DIR, exist_ok=True)         

    pdf = (batch_df.orderBy("car_id").toPandas())
    tmp = f"{OUT_FILE}.tmp.{uuid.uuid4().hex}"
    pdf.to_csv(tmp, index=False)                
    os.replace(tmp, OUT_FILE)

query = (snapshot_df.writeStream \
    .outputMode("complete") \
    .trigger(processingTime="10 seconds") \
    .foreachBatch(write_csv) \
    .option("checkpointLocation", CHECKPOINT) \
    .start())

query.awaitTermination()
