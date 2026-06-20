"""
Spark Structured Streaming job:
  Kafka topic "orders"  -->  parse JSON  -->  aggregate revenue per category
  -->  write results to HDFS (as Parquet) + console for live demo

Run inside the spark-master container with:
  /opt/spark/bin/spark-submit \
      --master spark://spark-master:7077 \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2 \
      /opt/spark-apps/streaming_job.py

Hosts are configurable via environment variables so the same script works
both in the multi-container docker-compose setup (hostnames: kafka, namenode)
and in the all-in-one single-container image (hostname: localhost for both).
"""
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, window, sum as _sum, count as _count
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, IntegerType, TimestampType

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "orders")
HDFS_NAMENODE = os.environ.get("HDFS_NAMENODE", "hdfs://namenode:9000")
HDFS_OUTPUT_PATH = f"{HDFS_NAMENODE}/pipeline/orders_agg"
HDFS_CHECKPOINT_PATH = f"{HDFS_NAMENODE}/pipeline/checkpoints/orders_agg"

order_schema = StructType([
    StructField("order_id", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("category", StringType()),
    StructField("product", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("country", StringType()),
])


def main():
    spark = (
        SparkSession.builder
        .appName("OrdersStreamingPipeline")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Read raw stream from Kafka
    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    # 2. Parse JSON value
    orders = (
        raw_stream
        .selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), order_schema).alias("data"))
        .select("data.*")
    )

    # 3. Windowed aggregation: total revenue + order count per category, per 1-min window
    agg = (
        orders
        .withWatermark("timestamp", "2 minutes")
        .groupBy(
            window(col("timestamp"), "1 minute"),
            col("category"),
        )
        .agg(
            _sum("total_amount").alias("total_revenue"),
            _count("order_id").alias("order_count"),
        )
        .select(
            col("window.start").alias("window_start"),
            col("window.end").alias("window_end"),
            col("category"),
            col("total_revenue"),
            col("order_count"),
        )
    )

    # 4a. Debug sink: print aggregates to console (visible in spark-worker logs) - great for demo
    console_query = (
        agg.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # 4b. Persist raw parsed orders to HDFS as Parquet (append mode, no aggregation needed here)
    hdfs_query = (
        orders.writeStream
        .format("parquet")
        .option("path", HDFS_OUTPUT_PATH)
        .option("checkpointLocation", HDFS_CHECKPOINT_PATH)
        .outputMode("append")
        .trigger(processingTime="30 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()