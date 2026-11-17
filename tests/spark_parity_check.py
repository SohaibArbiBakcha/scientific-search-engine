"""Parité Spark / Python pur (DoD S1-07). À lancer DANS le cluster :
docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/app/tests/spark_parity_check.py
"""
import json, sys
sys.path.insert(0, "/opt/app")
from pyspark.sql import SparkSession
from pyspark.sql.functions import udf, col
from pyspark.sql.types import ArrayType, StringType
from src.common.tokenizer import tokenize

spark = SparkSession.builder.appName("tokenizer-parity").getOrCreate()
spark.sparkContext.addPyFile("/opt/app/src/common/tokenizer.py")
N = 2000
rows = []
with open("/opt/app/data/raw/arxiv_cs.CL_2023-01_2025-06.jsonl", encoding="utf-8") as f:
    for i, line in enumerate(f):
        if i >= N: break
        d = json.loads(line); rows.append((d["arxiv_id"], d["title"] + " " + d["abstract"]))
tok = udf(lambda s: __import__("tokenizer").tokenize(s), ArrayType(StringType()))
spark_out = {r.id: r.t for r in spark.createDataFrame(rows, ["id", "text"]).select(col("id"), tok("text").alias("t")).collect()}
bad = [i for i, text in rows if spark_out[i] != tokenize(text)]
print(f"PARITY: {len(rows)-len(bad)}/{len(rows)} identical", "OK" if not bad else f"MISMATCH {bad[:5]}")
sys.exit(1 if bad else 0)
