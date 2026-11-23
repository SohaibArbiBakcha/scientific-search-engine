"""
Export distribué et idempotent depuis HDFS Parquet vers MongoDB Shardé.
Rôle : Ingénieur A & B (S1-11, S1-14, S2-01).
"""

import time
from pyspark.sql import SparkSession
from pymongo import MongoClient, UpdateOne

MONGO_URI = "mongodb://mongos:27017"
DB_NAME = "scientific_papers"
COLLECTION_NAME = "notices"
HDFS_PARQUET_PATH = "hdfs://namenode:8020/projet/processed/arxiv_tfidf_parquet"
BATCH_SIZE = 1000

def write_partition_to_mongo(partition):
    """Écrit une partition Spark dans MongoDB par micro-lots avec upsert."""
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection = db[COLLECTION_NAME]

    operations = []
    total_written = 0

    for row in partition:
        doc = row.asDict(recursive=True)
        arxiv_id = doc.get("arxiv_id")
        if not arxiv_id:
            continue
        doc["_id"] = arxiv_id
        primary_cat = doc.get("primary_category", "cs.CL")

        # Règle MongoDB Sharding : pour un upsert=True, la clé de sharding
        # (primary_category + arxiv_id) DOIT obligatoirement figurer dans le filtre de requête !
        operations.append(
            UpdateOne(
                {"primary_category": primary_cat, "arxiv_id": arxiv_id},
                {"$set": doc},
                upsert=True
            )
        )

        if len(operations) >= BATCH_SIZE:
            collection.bulk_write(operations, ordered=False)
            total_written += len(operations)
            operations = []

    if operations:
        collection.bulk_write(operations, ordered=False)
        total_written += len(operations)

    client.close()
    return [total_written]

def main():
    start_time = time.time()
    print(">>> [1/4] Initialisation Spark et lecture HDFS...")
    spark = SparkSession.builder \
        .appName("Arxiv_Mongo_Export") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(HDFS_PARQUET_PATH)
    total_hdfs = df.count()
    print(f"    Notices lues depuis HDFS : {total_hdfs}")

    print("\n>>> [2/4] Écriture distribuée vers MongoDB (mongos:27017)...")
    counts = df.rdd.mapPartitions(write_partition_to_mongo).collect()
    total_exported = sum(counts)
    print(f"    Notices envoyées : {total_exported}")
    spark.stop()

    print("\n>>> [3/4] Création des index NoSQL dans MongoDB...")
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    col = db[COLLECTION_NAME]

    # Index textuel pondéré (recherche par mots)
    col.create_index(
        [("title", "text"), ("abstract", "text")],
        weights={"title": 3, "abstract": 1},
        name="idx_text_search"
    )
    # Index de filtrage (par année et catégorie)
    col.create_index([("published_year", 1), ("primary_category", 1)], name="idx_year_cat")

    print("\n>>> [4/4] Vérification finale...")
    mongo_count = col.count_documents({})
    print(f"    Nombre de notices dans MongoDB : {mongo_count} / {total_hdfs}")

    sample = col.find_one({}, {"_id": 1, "title": 1, "top_keywords": 1})
    print(f"    Exemple inséré : {sample}")
    client.close()

    print(f"\n[SUCCÈS] Export terminé en {round(time.time() - start_time, 2)} s !")

if __name__ == "__main__":
    main()