"""
Job PySpark ETL : Nettoyage et conversion Parquet partitionné par année.
Rôle : Ingénieur A (Data Science & BI) - Tâches S1-09 & S1-12.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    to_timestamp,
    year,
    regexp_replace,
    trim,
    lower
)
import time

def main():
    start_time = time.time()

    # 1. Connexion au Master Spark du cluster
    print(">>> [1/6] Initialisation de la SparkSession...")
    spark = SparkSession.builder \
        .appName("Arxiv_ETL_Parquet") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()

    # Réduire le verbiage des logs
    spark.sparkContext.setLogLevel("WARN")

    # 2. Lecture distribuée depuis HDFS
    hdfs_raw_path = "hdfs://namenode:8020/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl"
    print(f">>> [2/6] Lecture du JSONL depuis HDFS : {hdfs_raw_path}")
    raw_df = spark.read.json(hdfs_raw_path)

    raw_count = raw_df.count()
    print(f"    Nombre de notices brutes chargées : {raw_count}")

    # 3. Dédoublonnage sur l'identifiant arXiv (conservation de la dernière version)
    print(">>> [3/6] Dédoublonnage par arxiv_id...")
    dedup_df = raw_df.dropDuplicates(["arxiv_id"])
    dedup_count = dedup_df.count()
    print(f"    Nombre de doublons éliminés : {raw_count - dedup_count}")

    # 4. Nettoyage du texte et extraction temporelle
    print(">>> [4/6] Nettoyage textuel et typage des colonnes...")
    # Remplacer les formules LaTeX ($...$), les sauts de lignes multiples et normaliser
    cleaned_df = dedup_df \
        .withColumn("published_ts", to_timestamp(col("published"))) \
        .withColumn("published_year", year(col("published_ts"))) \
        .withColumn("title_clean", trim(regexp_replace(col("title"), r"\s+", " "))) \
        .withColumn("abstract_clean", trim(regexp_replace(col("abstract"), r"\$[^\$]+\$", " "))) \
        .withColumn("abstract_clean", trim(regexp_replace(col("abstract_clean"), r"\s+", " ")))

    # 5. Profilage rapide : distribution par année
    print(">>> [5/6] Répartition des articles par année :")
    cleaned_df.groupBy("published_year").count().orderBy("published_year").show()

    # 6. Écriture en Parquet partitionné par année dans HDFS (IDEMPOTENT avec overwrite)
    hdfs_parquet_path = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
    print(f">>> [6/6] Écriture en Parquet partitionné vers : {hdfs_parquet_path}")
    
    cleaned_df.write \
        .mode("overwrite") \
        .partitionBy("published_year") \
        .parquet(hdfs_parquet_path)

    duration = round(time.time() - start_time, 2)
    print(f"\n[SUCCÈS] Pipeline ETL terminé en {duration} secondes !")
    print(f"Parquet disponible sur HDFS dans : {hdfs_parquet_path}")

    spark.stop()

if __name__ == "__main__":
    main()