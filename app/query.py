# query.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, explode, lit, log, sum as _sum
import sys

query_str = sys.argv[1] if len(sys.argv) > 1 else ""
query_terms = list(set(query_str.lower().split()))

spark = SparkSession.builder \
    .appName("BM25Search") \
    .config("spark.cassandra.connection.host", "cassandra-server") \
    .getOrCreate()

#Loading corpus metadata
res = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="corpus_info", keyspace="search_engine").load().collect()
if not res:
    print("Index is empty")
    sys.exit(0)
corpus_info = res[0]

N = corpus_info['n_docs']
avg_dl = corpus_info['avg_dl']

# Loading index data
vocabulary = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="vocabulary", keyspace="search_engine").load() \
    .filter(col("word").isin(query_terms))

postings = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="postings", keyspace="search_engine").load() \
    .filter(col("word").isin(query_terms))

doc_stats = spark.read.format("org.apache.spark.sql.cassandra") \
    .options(table="doc_stats", keyspace="search_engine").load()

# Calculate BM25
k1, b = 1.5, 0.75

idf_df = vocabulary.withColumn("idf", log((lit(N) - col("df") + 0.5) / (col("df") + 0.5) + 1.0))

scores = postings.join(idf_df, "word").join(doc_stats, "doc_id")

bm25_df = scores.withColumn("term_score", 
    col("idf") * (col("tf") * (k1 + 1)) / 
    (col("tf") + k1 * (1 - b + b * (col("doc_len") / lit(avg_dl))))
)

# Top 10 with Headlines
results = bm25_df.groupBy("doc_id", "title") \
    .agg(_sum("term_score").alias("score")) \
    .orderBy(col("score").desc()) \
    .select("doc_id", "title") \
    .limit(10)

results.show(truncate=False)
spark.stop()
