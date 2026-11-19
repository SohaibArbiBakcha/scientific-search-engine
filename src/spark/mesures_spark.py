"""
Mesures d'exécution Spark et plan d'exécution explain() (Tâche S2-05).
Rôle : Ingénieur A (Data Science & BI).
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import time
import statistics

def main():
    spark = SparkSession.builder \
        .appName("Arxiv_Spark_Measurements") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    parquet_path = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
    df = spark.read.parquet(parquet_path)

    print("=" * 60)
    print("1. PLAN D'EXÉCUTION DU FILTRAGE PAR ANNÉE (EXPLAIN)")
    print("=" * 60)
    # Filtrer sur l'année 2024
    query = df.filter(col("published_year") == 2024).select("arxiv_id", "title")
    query.explain(True)

    print("\n" + "=" * 60)
    print("2. MESURE DE LATENCE : MÉDIANE DE 3 ESSAIS (FILTRE 2024)")
    print("=" * 60)
    times = []
    for i in range(1, 4):
        start = time.time()
        c = query.count()
        elapsed = round(time.time() - start, 3)
        times.append(elapsed)
        cache_state = "cache froid (1er essai)" if i == 1 else "cache chaud"
        print(f"  Essai {i} ({cache_state}) : {elapsed}s (count={c})")

    med = statistics.median(times)
    print(f"\n>>> Médiane des 3 essais : {med}s")
    print(f"Phrase pour le rapport : 'Sur 46 844 notices, le filtrage par année prend une médiane de {med}s sur Parquet partitionné (3 essais, Spark 2 workers).'")
    print("=" * 60)

    spark.stop()

if __name__ == "__main__":
    main()