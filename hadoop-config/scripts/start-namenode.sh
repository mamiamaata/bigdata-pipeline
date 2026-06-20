#!/bin/bash
set -e

if [ ! -f /opt/hadoop/data/nameNode/current/VERSION ]; then
  echo "[namenode] No existing VERSION file found - formatting namenode..."
  "$HADOOP_HOME/bin/hdfs" namenode -format -force -nonInteractive
else
  echo "[namenode] Existing namenode data found - skipping format."
fi

exec "$HADOOP_HOME/bin/hdfs" namenode
