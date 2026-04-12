#!/bin/bash
# store_index.sh

echo "Starting Spark StoreIndex..."

sleep 10

spark-submit \
    --master local[*] \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.2.0 \
    --conf spark.cassandra.connection.host=cassandra-server \
    store_index.py
