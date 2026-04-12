# store_index.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import split, col, explode

from cassandra.cluster import Cluster

# Create Keyspace and tables
cluster = Cluster(['cassandra-server'])
session = cluster.connect()
session.execute("CREATE KEYSPACE IF NOT EXISTS search_engine WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};")
session.execute("CREATE TABLE IF NOT EXISTS search_engine.vocabulary (word text PRIMARY KEY, df int);")
session.execute("CREATE TABLE IF NOT EXISTS search_engine.postings (word text, doc_id text, tf int, PRIMARY KEY (word, doc_id));")
session.execute("CREATE TABLE IF NOT EXISTS search_engine.doc_stats (doc_id text PRIMARY KEY, title text, doc_len int);")
session.execute("CREATE TABLE IF NOT EXISTS search_engine.corpus_info (id text PRIMARY KEY, n_docs bigint, avg_dl double);")
cluster.shutdown()


KEYSPACE = "search_engine"

spark = SparkSession.builder \
    .appName("StoreIndex") \
    .config("spark.cassandra.connection.host", "cassandra-server") \
    .getOrCreate()

# Read data from HDFS after MapReduce
raw_data = spark.read.text("/indexer/index/part-*")

terms_raw = raw_data.filter(col("value").startswith("TERM")) \
    .withColumn("parts", split(col("value"), "\t")) \
    .select(
        col("parts")[1].alias("word"),
        col("parts")[2].alias("postings_str"),
        col("parts")[3].cast("int").alias("df")
    )

# Save Vocabulary
vocabulary = terms_raw.select("word", "df")
vocabulary.write.format("org.apache.spark.sql.cassandra") \
    .options(table="vocabulary", keyspace=KEYSPACE).mode("append").save()

# Save Postings
postings = terms_raw.withColumn("pair", explode(split(col("postings_str"), ","))) \
    .select(
        "word",
        split(col("pair"), ":")[0].alias("doc_id"),
        split(col("pair"), ":")[1].cast("int").alias("tf")
    )
postings.write.format("org.apache.spark.sql.cassandra") \
    .options(table="postings", keyspace=KEYSPACE).mode("append").save()

stats_raw = raw_data.filter(col("value").startswith("STAT")) \
    .withColumn("parts", split(col("value"), "\t")) \
    .withColumn("data", split(col("parts")[1], ":")) \
    .select(
        col("data")[0].alias("doc_id"),
        col("data")[1].alias("title"), # Добавили заголовок
        col("data")[2].cast("int").alias("doc_len")
    )

stats_raw.write.format("org.apache.spark.sql.cassandra") \
    .options(table="doc_stats", keyspace=KEYSPACE).mode("append").save()

n_docs = stats_raw.count()
avg_dl_row = stats_raw.agg({"doc_len": "avg"}).collect()[0][0]
avg_dl = float(avg_dl_row) if avg_dl_row else 0.0

corpus_stats = spark.createDataFrame([("global", n_docs, avg_dl)], ["id", "n_docs", "avg_dl"])
corpus_stats.write.format("org.apache.spark.sql.cassandra") \
    .options(table="corpus_info", keyspace=KEYSPACE).mode("append").save()

spark.stop()
