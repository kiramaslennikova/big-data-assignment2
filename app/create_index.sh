#!/bin/bash
# create_index.sh

INPUT=${1:-/input/data}
OUTPUT=/indexer/index
hdfs dfs -rm -r -f $OUTPUT

sed -i 's/\r$//' mapreduce/mapper1.py
sed -i 's/\r$//' mapreduce/reducer1.py
chmod +x mapreduce/mapper1.py mapreduce/reducer1.py

hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming*.jar \
  -input "$INPUT/*" \
  -output $OUTPUT \
  -mapper "python3 mapper1.py" \
  -reducer "python3 reducer1.py" \
  -file mapreduce/mapper1.py \
  -file mapreduce/reducer1.py

echo "Index created in HDFS at $OUTPUT"
