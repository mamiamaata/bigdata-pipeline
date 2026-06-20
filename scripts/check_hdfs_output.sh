#!/bin/bash
# Lists the parquet files written by Spark into HDFS - use this to prove the pipeline works end-to-end.

echo "=== Files in /pipeline/orders_agg ==="
docker exec -i namenode /opt/hadoop/bin/hdfs dfs -ls -R /pipeline/orders_agg

echo ""
echo "=== HDFS disk usage report ==="
docker exec -i namenode /opt/hadoop/bin/hdfs dfsadmin -report
