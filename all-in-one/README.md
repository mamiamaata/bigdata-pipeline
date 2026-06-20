# All-in-One Big Data Image

A **single Docker image** bundling Apache Kafka, Apache Spark, Apache Hadoop
(HDFS), and the Python order producer, all running together inside one
container. Built for university/demo purposes where a single combined image
is required.

> **Note:** for a real/production deployment, splitting each tool into its
> own container (as in `../docker-compose.yml`) is the standard and more
> robust approach — each service can be scaled, restarted, and monitored
> independently. This all-in-one image trades that robustness for the
> simplicity of "one image, one container, everything inside."

## Versions Bundled

| Component | Version |
|---|---|
| Apache Hadoop | 3.4.3 |
| Apache Spark | 4.0.2 |
| Apache Kafka | 4.2.0 (KRaft mode) |
| Java | 17 (Eclipse Temurin) |
| Python | 3 (system, via apt) |

## Build

From the **repository root** (not from inside `all-in-one/`), since the
Dockerfile needs access to `producer/` and `spark-apps/`:

```bash
cd bigdata-pipeline
docker build -t bigdata-allinone:1.0 -f all-in-one/Dockerfile .
```

This takes several minutes the first time (downloads ~1GB+ of Hadoop, Spark,
and Kafka tarballs).

## Run

```bash
docker run -d \
  --name bigdata-allinone \
  -p 9092:9092 \
  -p 9870:9870 \
  -p 9000:9000 \
  -p 7077:7077 \
  -p 8080:8080 \
  -p 8081:8081 \
  bigdata-allinone:1.0
```

The container starts, in order:
1. HDFS NameNode + DataNode
2. Kafka broker (KRaft mode, topic `orders` auto-created)
3. Spark master + worker
4. The Python order producer (background)
5. The Spark Structured Streaming job (foreground — keeps the container alive)

## Watch it work

```bash
docker logs -f bigdata-allinone
```

You'll see the same live windowed-aggregation tables as the multi-container
setup, printed every 10 seconds.

## Web UIs

| UI | URL |
|---|---|
| HDFS NameNode | http://localhost:9870 |
| Spark Master | http://localhost:8080 |
| Spark Worker | http://localhost:8081 |

## Verify HDFS output

```bash
docker exec -i bigdata-allinone /opt/hadoop/bin/hdfs dfs -ls -R /pipeline/orders_agg
```

## Push to Docker Hub

```bash
docker tag bigdata-allinone:1.0 <your-dockerhub-username>/bigdata-allinone:1.0
docker login
docker push <your-dockerhub-username>/bigdata-allinone:1.0
```

## Stop / Remove

```bash
docker stop bigdata-allinone
docker rm bigdata-allinone
```
