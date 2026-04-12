#!/bin/bash
# prepare_data.sh

hdfs dfs -rm -r /data /input/data /o.parquet
rm -rf data && mkdir data

hdfs dfs -put o.parquet /o.parquet

# First, launch Spark
spark-submit prepare_data.py --phase1

# Put files to HDFS
hdfs dfs -put data /data

# Run Spark again to create an RDD from these files.
spark-submit prepare_data.py --phase2
