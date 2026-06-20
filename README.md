# Big Data Pipeline: Kafka → Spark → Hadoop (Dockerized)

A fully containerized streaming data pipeline demonstrating the integration of
**Apache Kafka**, **Apache Spark (Structured Streaming)**, and **Apache Hadoop (HDFS)**,
orchestrated entirely with **Docker Compose**.

## Architecture

```
┌──────────────┐     ┌─────────────┐     ┌──────────────────────┐     ┌─────────────┐
│   Producer    │────▶│    Kafka     │────▶│  Spark Structured     │────▶│    HDFS      │
│ (Python app)  │     │ topic:orders │     │     Streaming         │     │ (NameNode +  │
│ fake e-comm   │     │  (KRaft mode)│     │ parses JSON, windows, │     │  DataNode)   │
│   orders      │     │              │     │   aggregates revenue  │     │ stores output│
└──────────────┘     └─────────────┘     └──────────────────────┘     └─────────────┘
```

**Flow:** the `producer` container continuously generates fake e-commerce order
events (random product, category, price, quantity, country) and publishes them
as JSON to the Kafka topic `orders`. A Spark Structured Streaming job
(`spark-apps/streaming_job.py`) subscribes to that topic, parses the JSON,
computes a 1-minute windowed aggregation (revenue + order count per category),
prints it live to the console (for the demo), and persists the parsed orders
as Parquet files into HDFS.

## Component Versions

| Component | Version | Docker Image |
|---|---|---|
| Apache Kafka | 4.2.0 (KRaft, no ZooKeeper) | `apache/kafka:4.2.0` |
| Apache Spark | 4.0.2 | `apache/spark:4.0.2-scala2.13-java17-python3-ubuntu` |
| Apache Hadoop | 3.4.3 | `apache/hadoop:3.4.3` |
| Kafka UI | latest | `provectuslabs/kafka-ui:latest` |

> Versions verified against official Docker Hub tags as of June 2026 (pinned to
> confirmed-available image tags rather than the very latest patch release, to
> guarantee the images pull successfully).

## Prerequisites

- Docker Engine 24+ and Docker Compose v2
- ~6 GB of free RAM for all containers
- Ports free on host: `9092, 9870, 9000, 9864, 7077, 8080, 8081, 8085`

## How to Run

### 1. Clone and start the cluster

```bash
git clone <your-repo-url>
cd bigdata-pipeline
docker compose up -d --build
```

Wait ~30-60 seconds for all services to become healthy. Check status with:

```bash
docker compose ps
```

### 2. Initialize HDFS directories

```bash
./scripts/init_hdfs.sh
```

### 3. Create the Kafka topic

```bash
./scripts/init_kafka_topic.sh
```

(The producer container starts automatically and will begin publishing
events as soon as Kafka is healthy — you don't need to start it manually.)

### 4. Submit the Spark Streaming job

```bash
./scripts/run_spark_job.sh
```

This runs in the foreground and prints live windowed aggregates to your
terminal every 10 seconds, e.g.:

```
+-------------------+-------------------+-----------+-------------+-----------+
|window_start        |window_end          |category   |total_revenue|order_count|
+-------------------+-------------------+-----------+-------------+-----------+
|2026-06-20 14:01:00 |2026-06-20 14:02:00 |electronics|842.13       |6          |
|2026-06-20 14:01:00 |2026-06-20 14:02:00 |books      |213.40       |3          |
+-------------------+-------------------+-----------+-------------+-----------+
```

### 5. Verify data landed in HDFS

In a second terminal:

```bash
./scripts/check_hdfs_output.sh
```

You should see `.parquet` part-files under `/pipeline/orders_agg`.

## Web UIs (for screenshots / demo)

| UI | URL |
|---|---|
| Kafka UI (topics, messages, consumers) | http://localhost:8085 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |
| HDFS NameNode | http://localhost:9870 |
| HDFS DataNode | http://localhost:9864 |

## Project Structure

```
bigdata-pipeline/
├── docker-compose.yml          # orchestrates all services
├── hadoop-config/              # core-site.xml, hdfs-site.xml
├── producer/                   # Kafka producer (Python)
│   ├── Dockerfile
│   ├── producer.py
│   └── requirements.txt
├── spark-apps/
│   └── streaming_job.py        # Spark Structured Streaming job
├── scripts/                    # convenience shell scripts
│   ├── init_hdfs.sh
│   ├── init_kafka_topic.sh
│   ├── run_spark_job.sh
│   └── check_hdfs_output.sh
└── data/                       # bind-mounted persistent volumes (gitignored)
```

## Stopping the Cluster

```bash
docker compose down          # stop containers, keep data
docker compose down -v       # stop and wipe all data volumes
```

## Notes / Design Decisions

- **Kafka 4.x uses KRaft mode** (no ZooKeeper) — this is the modern standard
  since Kafka 4.0 fully removed ZooKeeper dependency.
- **Hadoop is run with a single NameNode + single DataNode** (replication
  factor 1) since this is a learning/demo environment, not production scale.
- **Spark runs in standalone cluster mode** (one master, one worker) rather
  than local mode, to demonstrate genuine distributed submission via
  `spark-submit --master spark://...`.
- HDFS permission checks are disabled in `hdfs-site.xml` to simplify the
  demo (avoids UID/GID headaches between containers).
