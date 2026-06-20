#!/bin/bash
# Creates the HDFS directories used by the pipeline.
# Run this once after the cluster is up.

docker exec -i namenode /opt/hadoop/bin/hdfs dfs -mkdir -p /pipeline/orders_agg
docker exec -i namenode /opt/hadoop/bin/hdfs dfs -mkdir -p /pipeline/checkpoints
docker exec -i namenode /opt/hadoop/bin/hdfs dfs -ls /pipeline
