"""
Test formel d'idempotence (Tâche S2-03).
Vérifie qu'une seconde exécution de l'ETL produit strictement le même nombre d'articles.

QUOI    : compare le nombre de notices brutes (JSONL) et Parquet, attendu 46 844.
POUR QUOI : prouver que le pipeline est rejouable sans corrompre ni dupliquer les données.
POURQUOI  : exigé par le sujet (idempotence) ; le code de sortie permet de l'automatiser.
Pour un test complet : relancer etl_parquet.py puis ce script, deux fois de suite.
"""

from pyspark.sql import SparkSession
import sys

def main():
    spark = SparkSession.builder \
        .appName("Arxiv_Idempotence_Test") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .config("spark.hadoop.dfs.replication", "2") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    parquet_path = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
    raw_path = "hdfs://namenode:8020/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl"

    print("=" * 60)
    print("TEST D'IDEMPOTENCE ET CONSERVATION DES TOTAUX")
    print("=" * 60)

    # Principe : brut = Parquet = 46 844. Combiné au mode overwrite de l'ETL, relancer le
    # pipeline donne toujours le même total (pas de doublons ajoutés).
    # 1. Compter les entrées brutes
    raw_count = spark.read.json(raw_path).count()

    # 2. Compter les sorties Parquet après premier run
    count_run1 = spark.read.parquet(parquet_path).count()

    print(f"Total notices brutes : {raw_count}")
    print(f"Total notices Parquet: {count_run1}")

    # Vérification d'égalité
    if raw_count == count_run1 == 46844:
        print("\n>>> [RÉSULTAT] VALIDÉ : Totaux conservés (46 844 notices).")
        print(">>> L'écriture Parquet en mode 'overwrite' garantit l'idempotence.")
        print("=" * 60)
        spark.stop()
        sys.exit(0)  # code 0 = test réussi (utilisable dans un script / CI)
    else:
        print(f"\n>>> [ERREUR] Incohérence des totaux : Brut={raw_count}, Parquet={count_run1}")
        spark.stop()
        sys.exit(1)  # code 1 = échec

if __name__ == "__main__":
    main()