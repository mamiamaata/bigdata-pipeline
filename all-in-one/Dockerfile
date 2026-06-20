# =============================================================================
# All-in-One Big Data Image: Kafka 4.2.0 + Spark 4.0.2 + Hadoop 3.4.3
# Single container demonstrating all four tools running together.
# (For a real deployment, separate containers per service is preferred --
#  see ../docker-compose.yml for that production-style setup.)
# =============================================================================
FROM eclipse-temurin:17-jdk-jammy

LABEL maintainer="bigdata-project"
LABEL description="Single image bundling Kafka, Spark, Hadoop and a Python producer for a Big Data university project"

ENV DEBIAN_FRONTEND=noninteractive

# -----------------------------------------------------------------------------
# OS dependencies
# -----------------------------------------------------------------------------
RUN apt-get update && apt-get install -y --no-install-recommends \
        wget \
        curl \
        python3 \
        python3-pip \
        procps \
        netcat-openbsd \
        ssh \
        && rm -rf /var/lib/apt/lists/*

# -----------------------------------------------------------------------------
# Versions (kept as build args so they're easy to bump later)
# -----------------------------------------------------------------------------
ARG HADOOP_VERSION=3.4.3
ARG SPARK_VERSION=4.1.1
ARG SPARK_HADOOP_VERSION=hadoop3
ARG KAFKA_VERSION=4.2.0
ARG SCALA_VERSION=2.13

ENV HADOOP_HOME=/opt/hadoop
ENV SPARK_HOME=/opt/spark
ENV KAFKA_HOME=/opt/kafka
ENV PATH=$PATH:$HADOOP_HOME/bin:$SPARK_HOME/bin:$KAFKA_HOME/bin

# -----------------------------------------------------------------------------
# Apache Hadoop
# -----------------------------------------------------------------------------
RUN wget -q "https://archive.apache.org/dist/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz" \
    && test -s "hadoop-${HADOOP_VERSION}.tar.gz" || (echo "ERROR: Hadoop ${HADOOP_VERSION} download failed or is empty - check the version exists at archive.apache.org/dist/hadoop/common/" && exit 1) \
    && tar -xzf "hadoop-${HADOOP_VERSION}.tar.gz" -C /opt/ \
    && mv "/opt/hadoop-${HADOOP_VERSION}" "$HADOOP_HOME" \
    && rm "hadoop-${HADOOP_VERSION}.tar.gz"

# -----------------------------------------------------------------------------
# Apache Spark
# -----------------------------------------------------------------------------
RUN wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-${SPARK_HADOOP_VERSION}.tgz" \
    && test -s "spark-${SPARK_VERSION}-bin-${SPARK_HADOOP_VERSION}.tgz" || (echo "ERROR: Spark ${SPARK_VERSION} download failed or is empty - check the version exists at archive.apache.org/dist/spark/" && exit 1) \
    && tar -xzf "spark-${SPARK_VERSION}-bin-${SPARK_HADOOP_VERSION}.tgz" -C /opt/ \
    && mv "/opt/spark-${SPARK_VERSION}-bin-${SPARK_HADOOP_VERSION}" "$SPARK_HOME" \
    && rm "spark-${SPARK_VERSION}-bin-${SPARK_HADOOP_VERSION}.tgz"

# -----------------------------------------------------------------------------
# Apache Kafka (KRaft mode, no ZooKeeper)
# -----------------------------------------------------------------------------
RUN wget -q "https://archive.apache.org/dist/kafka/${KAFKA_VERSION}/kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" \
    && test -s "kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" || (echo "ERROR: Kafka ${KAFKA_VERSION} download failed or is empty - check the version exists at archive.apache.org/dist/kafka/" && exit 1) \
    && tar -xzf "kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz" -C /opt/ \
    && mv "/opt/kafka_${SCALA_VERSION}-${KAFKA_VERSION}" "$KAFKA_HOME" \
    && rm "kafka_${SCALA_VERSION}-${KAFKA_VERSION}.tgz"

# -----------------------------------------------------------------------------
# Python producer dependencies
# -----------------------------------------------------------------------------
COPY producer/requirements.txt /opt/producer/requirements.txt
RUN pip3 install --no-cache-dir -r /opt/producer/requirements.txt

COPY producer/producer.py /opt/producer/producer.py
COPY spark-apps/streaming_job.py /opt/spark-apps/streaming_job.py
COPY all-in-one/entrypoint.sh /entrypoint.sh
COPY all-in-one/config/core-site.xml $HADOOP_HOME/etc/hadoop/core-site.xml
COPY all-in-one/config/hdfs-site.xml $HADOOP_HOME/etc/hadoop/hdfs-site.xml

# Hadoop needs JAVA_HOME explicitly set in its own env script
RUN echo "export JAVA_HOME=$(dirname $(dirname $(readlink -f $(which java))))" >> "$HADOOP_HOME/etc/hadoop/hadoop-env.sh"

# Passwordless SSH to localhost (required by some Hadoop start scripts)
RUN mkdir -p /root/.ssh \
    && ssh-keygen -t rsa -P '' -f /root/.ssh/id_rsa \
    && cat /root/.ssh/id_rsa.pub >> /root/.ssh/authorized_keys \
    && chmod 0600 /root/.ssh/authorized_keys \
    && printf "Host localhost\n  StrictHostKeyChecking no\nHost 0.0.0.0\n  StrictHostKeyChecking no\n" > /root/.ssh/config

RUN chmod +x /entrypoint.sh \
    && mkdir -p /tmp/hadoop-data/nameNode /tmp/hadoop-data/dataNode /tmp/kafka-logs

# Kafka KRaft cluster ID (static, fine for a single-node demo)
ENV CLUSTER_ID="MkU3OEVBNTcwNTJENDM2Qk"

EXPOSE 9092 9870 9000 7077 8080 8081 4040

ENTRYPOINT ["/entrypoint.sh"]
