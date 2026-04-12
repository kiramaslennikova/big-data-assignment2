# prepare_data.py

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import BooleanType
import os
import sys

# Function to check that text is plain text (not JSON/XML/HTML)
def is_plain_text(text):
    if text is None: return False
    text = text.strip()
    if len(text) < 10: return False
    head = text[:100].lstrip().lower()
    if head.startswith(("<?xml", "<!doctype", "<html", "<!--")):
        return False
    if text.startswith(("{", "[")) and text.endswith(("}", "]")):
        return False
    return True

is_plain_udf = udf(is_plain_text, BooleanType())

spark = SparkSession.builder.appName('Data Prep').getOrCreate()
sc = spark.sparkContext

phase = sys.argv[1] if len(sys.argv) > 1 else "--phase1"

if phase == "--phase1":
    df = spark.read.parquet("/o.parquet")
    selected = df.filter(col("text").isNotNull()) \
        .filter(is_plain_udf(col("text"))) \
        .select("id", "title", "text").limit(1000)

    if not os.path.exists('data'): os.makedirs('data')

    for row in selected.collect():
        # Title cleaning
        clean_title = str(row['title']).replace(" ", "_").replace("/", "-")
        filename = f"data/{row['id']}_{clean_title}.txt"
        with open(filename, "w", encoding="utf-8") as f:
            f.write(row['text'])
    print("Local files created and validated.")

elif phase == "--phase2":
    raw_rdd = sc.wholeTextFiles("/data/*.txt")

    def transform_to_row(item):
        path, content = item
        filename = path.split("/")[-1].replace(".txt", "")
        parts = filename.split("_")
        doc_id = parts[0]
        doc_title = "_".join(parts[1:])
        clean_text = content.replace("\n", " ").replace("\r", " ").strip()
        return f"{doc_id}\t{doc_title}\t{clean_text}"

    transformed_rdd = raw_rdd.map(transform_to_row)
    transformed_rdd.coalesce(1).saveAsTextFile("/input/data")
    print("RDD saved to HDFS /input/data.")

spark.stop()
