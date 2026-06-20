#!/bin/bash
# Submits the streaming job to the Spark cluster.
# Run this AFTER `docker compose up -d` and after Kafka/HDFS are healthy.

docker exec -i spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.2,org.apache.hadoop:hadoop-client:3.4.3 \
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:9000 \
  /opt/spark-apps/streaming_job.py
