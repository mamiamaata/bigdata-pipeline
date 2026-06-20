#!/bin/bash
# Creates the Kafka "orders" topic explicitly (auto-create is also enabled, but this is cleaner for a demo).

docker exec -i kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --if-not-exists \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --partitions 3 \
  --replication-factor 1

docker exec -i kafka /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --bootstrap-server localhost:9092 \
  --topic orders
