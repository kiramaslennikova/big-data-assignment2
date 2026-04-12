#!/bin/bash
# search.sh

if [ -z "$1" ]; then
    echo "Usage: ./search.sh 'your query'"
    exit 1
fi

source .venv/bin/activate

export PYSPARK_DRIVER_PYTHON=$(which python)
export PYSPARK_PYTHON=./.venv/bin/python


spark-submit \
    --master yarn \
    --archives /app/.venv.tar.gz#.venv \
    --packages com.datastax.spark:spark-cassandra-connector_2.12:3.2.0 \
    --conf spark.cassandra.connection.host=cassandra-server \
    query.py "$1"
