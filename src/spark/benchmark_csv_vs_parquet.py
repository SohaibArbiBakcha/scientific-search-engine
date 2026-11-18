"""
Benchmark comparatif : Lecture JSON brut vs Parquet partitionné.
Rôle : Ingénieur A (Data Science & BI) - Tâche S2-05 (mesure Spark).
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import time

def measure(label, func):
    """Chronomètre une opération Spark et retourne le temps en secondes."""
    start = time.time()
    result = func()
    elapsed = round(time.time() - start, 2)
    print(f"  [{label}] Résultat : {result} articles | Durée : {elapsed}s")
    return elapsed

def main():
    spark = SparkSession.builder \
        .appName("Arxiv_Benchmark") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    json_path    = "hdfs://namenode:8020/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl"
    parquet_path = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
    annee_cible  = 2024

    print("=" * 60)
    print(f"BENCHMARK : filtrer les articles de {annee_cible}")
    print("=" * 60)

    # -- JSON brut --
    print("\n>>> TEST 1 : Lecture JSON brut (scan complet du fichier 78 Mo)")
    df_json = spark.read.json(json_path)
    t_json = measure(
        "JSON",
        lambda: df_json.filter(
            col("published").startswith(str(annee_cible))
        ).count()
    )

    # -- Parquet partitionné --
    print("\n>>> TEST 2 : Lecture Parquet partitionné (Partition Pruning actif)")
    df_parquet = spark.read.parquet(parquet_path)
    t_parquet = measure(
        "Parquet",
        lambda: df_parquet.filter(
            col("published_year") == annee_cible
        ).count()
    )

    # -- Résumé --
    gain = round(t_json / t_parquet, 1)
    print("\n" + "=" * 60)
    print("RÉSUMÉ POUR LE RAPPORT :")
    print(f"  JSON brut    : {t_json}s  (scan de 78 Mo en entier)")
    print(f"  Parquet 2024 : {t_parquet}s  (lit UNIQUEMENT le dossier published_year=2024/)")
    print(f"  → Parquet est {gain}x plus rapide que JSON brut")
    print("=" * 60)

    spark.stop()

if __name__ == "__main__":
    main()
    