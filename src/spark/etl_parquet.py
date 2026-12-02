"""
Job PySpark ETL : nettoyage + conversion en Parquet partitionné par année.
Rôle : Ingénieur A (Data Science & BI) - Tâches S1-09 & S1-12.

QUOI    : lit le JSONL brut dans HDFS, dédoublonne, nettoie le texte, écrit du Parquet.
POUR QUOI : produire un jeu de données propre, typé et rapide à lire pour le TF-IDF,
            MongoDB et les benchmarks (S2-05).
POURQUOI  : Parquet est colonnaire et compressé ; le partitionnement par année permet le
            "partition pruning" (Spark ne lit que le dossier de l'année demandée).

Lancement (depuis le conteneur spark-master) :
    spark-submit --master spark://spark-master:7077 /opt/app/src/spark/etl_parquet.py
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,            # référence à une colonne
    to_timestamp,   # texte ISO -> timestamp
    year,           # extrait l'année d'un timestamp
    regexp_replace, # remplacement par expression régulière
    trim,           # supprime les espaces en début/fin
    lower           # (importé mais non utilisé)
)
import time

def main():
    start_time = time.time()

    # 1. Connexion au Master Spark du cluster
    #    fs.defaultFS indique à Spark où se trouve HDFS (le namenode).
    print(">>> [1/6] Initialisation de la SparkSession...")
    spark = SparkSession.builder \
        .appName("Arxiv_ETL_Parquet") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .config("spark.hadoop.dfs.replication", "2") \
        .getOrCreate()

    # Réduire le verbiage des logs
    spark.sparkContext.setLogLevel("WARN")

    # 2. Lecture distribuée depuis HDFS (chaque worker lit ses blocs de 16 Mo)
    hdfs_raw_path = "hdfs://namenode:8020/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl"
    print(f">>> [2/6] Lecture du JSONL depuis HDFS : {hdfs_raw_path}")
    raw_df = spark.read.json(hdfs_raw_path)

    # Comptage brut : sert de référence pour le rapport (brut vs nettoyé)
    raw_count = raw_df.count()
    print(f"    Nombre de notices brutes chargées : {raw_count}")

    # 3. Dédoublonnage sur l'identifiant arXiv (clé unique d'une notice).
    #    Le corpus n'a normalement aucun doublon : on le re-vérifie dans Spark.
    print(">>> [3/6] Dédoublonnage par arxiv_id...")
    dedup_df = raw_df.dropDuplicates(["arxiv_id"])
    dedup_count = dedup_df.count()
    print(f"    Nombre de doublons éliminés : {raw_count - dedup_count}")

    # 4. Nettoyage du texte et extraction temporelle
    print(">>> [4/6] Nettoyage textuel et typage des colonnes...")
    # published_ts / published_year : date typée + année (clé de partitionnement Parquet).
    # title_clean : espaces multiples et retours à la ligne ramenés à un seul espace.
    # abstract_clean : formules LaTeX $...$ retirées (bruit pour la recherche),
    #                  puis espaces normalisés.
    cleaned_df = dedup_df \
        .withColumn("published_ts", to_timestamp(col("published"))) \
        .withColumn("published_year", year(col("published_ts"))) \
        .withColumn("title_clean", trim(regexp_replace(col("title"), r"\s+", " "))) \
        .withColumn("abstract_clean", trim(regexp_replace(col("abstract"), r"\$[^\$]+\$", " "))) \
        .withColumn("abstract_clean", trim(regexp_replace(col("abstract_clean"), r"\s+", " ")))

    # 5. Profilage rapide : distribution par année (contrôle qualité pour le rapport,
    #    attendu : 2023 = 13 603, 2024 = 20 689, 2025 = 12 552)
    print(">>> [5/6] Répartition des articles par année :")
    cleaned_df.groupBy("published_year").count().orderBy("published_year").show()

    # 6. Écriture en Parquet partitionné par année dans HDFS.
    #    mode("overwrite") rend le job IDEMPOTENT : relancer = même résultat, sans doublons.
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
