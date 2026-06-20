#!/bin/bash
set -e

echo "=================================================================="
echo " Starting All-in-One Big Data Container"
echo " Hadoop $(${HADOOP_HOME}/bin/hadoop version | head -n1)"
echo " Spark  $(${SPARK_HOME}/bin/spark-submit --version 2>&1 | grep -m1 version)"
echo " Kafka  ${KAFKA_HOME}"
echo "=================================================================="

# -----------------------------------------------------------------------
# 1. SSH setup (Hadoop scripts expect passwordless SSH to localhost)
# -----------------------------------------------------------------------
service ssh start 2>/dev/null || true

# -----------------------------------------------------------------------
# 2. Format and start HDFS NameNode + DataNode (single-node, in-process)
# -----------------------------------------------------------------------
if [ ! -d /tmp/hadoop-data/nameNode/current ]; then
    echo "[entrypoint] Formatting HDFS NameNode..."
    "$HADOOP_HOME/bin/hdfs" namenode -format -force -nonInteractive
fi

echo "[entrypoint] Starting HDFS NameNode..."
"$HADOOP_HOME/bin/hdfs" --daemon start namenode

echo "[entrypoint] Starting HDFS DataNode..."
"$HADOOP_HOME/bin/hdfs" --daemon start datanode

sleep 5

# -----------------------------------------------------------------------
# 3. Start Kafka (KRaft mode, single node, single process)
# -----------------------------------------------------------------------
echo "[entrypoint] Preparing Kafka storage (KRaft)..."
KAFKA_CONFIG="$KAFKA_HOME/config/server.properties"

if [ ! -f /tmp/kafka-logs/meta.properties ]; then
    "$KAFKA_HOME/bin/kafka-storage.sh" format \
        -t "$CLUSTER_ID" \
        -c "$KAFKA_CONFIG" \
        --standalone \
        --ignore-formatted
fi

echo "[entrypoint] Starting Kafka broker..."
"$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_CONFIG"

echo "[entrypoint] Waiting for Kafka to become available..."
for i in $(seq 1 30); do
    if "$KAFKA_HOME/bin/kafka-broker-api-versions.sh" --bootstrap-server localhost:9092 >/dev/null 2>&1; then
        echo "[entrypoint] Kafka is up."
        break
    fi
    sleep 2
done

# -----------------------------------------------------------------------
# 4. Create the Kafka topic
# -----------------------------------------------------------------------
"$KAFKA_HOME/bin/kafka-topics.sh" --create --if-not-exists \
    --bootstrap-server localhost:9092 \
    --topic orders --partitions 3 --replication-factor 1

# -----------------------------------------------------------------------
# 5. Create HDFS output directories
# -----------------------------------------------------------------------
"$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /pipeline/orders_agg
"$HADOOP_HOME/bin/hdfs" dfs -mkdir -p /pipeline/checkpoints

# -----------------------------------------------------------------------
# 6. Start Spark master + worker (standalone, in-process)
# -----------------------------------------------------------------------
echo "[entrypoint] Starting Spark master..."
"$SPARK_HOME/sbin/start-master.sh" --host localhost --port 7077 --webui-port 8080

sleep 5

echo "[entrypoint] Starting Spark worker..."
"$SPARK_HOME/sbin/start-worker.sh" spark://localhost:7077 --webui-port 8081

sleep 5

# -----------------------------------------------------------------------
# 7. Start the Python order producer in the background
# -----------------------------------------------------------------------
echo "[entrypoint] Starting order producer..."
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 KAFKA_TOPIC=orders EVENTS_PER_SECOND=2 \
    python3 /opt/producer/producer.py > /var/log/producer.log 2>&1 &

sleep 5

# -----------------------------------------------------------------------
# 8. Submit the Spark Structured Streaming job in the foreground
#    (this is what keeps the container alive)
# -----------------------------------------------------------------------
echo "[entrypoint] Submitting Spark Structured Streaming job..."
echo "[entrypoint] Web UIs: HDFS http://localhost:9870 | Spark http://localhost:8080"
echo "=================================================================="

export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC=orders
export HDFS_NAMENODE=hdfs://localhost:9000

exec "$SPARK_HOME/bin/spark-submit" \
    --master spark://localhost:7077 \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.1 \
    --conf spark.hadoop.fs.defaultFS=hdfs://localhost:9000 \
    /opt/spark-apps/streaming_job.py
