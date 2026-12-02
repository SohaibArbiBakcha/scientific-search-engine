"""
Export distribué et idempotent depuis HDFS Parquet vers MongoDB shardé.
Rôle : Ingénieur A & B (S1-11, S1-14, S2-01).

QUOI    : Spark lit le Parquet enrichi et écrit chaque notice dans scientific_papers.notices
          via mongos, puis crée les index (texte pondéré + année/catégorie).
POUR QUOI : alimenter la couche de SERVICE (Mongo) à partir du calcul hors-ligne (Spark).
POURQUOI  : upsert par lots depuis les workers = parallèle et rechargeable sans doublons.

Lancement (spark-master, avec pymongo installé) :
    spark-submit --master spark://spark-master:7077 /opt/app/src/nosql/mongo_upsert.py
"""

import time
from pyspark.sql import SparkSession
from pymongo import MongoClient, UpdateOne

# Constantes de connexion. On passe TOUJOURS par mongos (le routeur), jamais directement
# par un shard : c'est lui qui répartit les documents entre shard01rs et shard02rs.
MONGO_URI = "mongodb://mongos:27017"
DB_NAME = "scientific_papers"
COLLECTION_NAME = "notices"
HDFS_PARQUET_PATH = "hdfs://namenode:8020/projet/processed/arxiv_tfidf_parquet"
BATCH_SIZE = 1000  # opérations par bulk_write (compromis mémoire / aller-retours réseau)

def write_partition_to_mongo(partition):
    """Écrit une partition Spark dans MongoDB par micro-lots avec upsert.

    Exécutée sur chaque worker (mapPartitions). Le client Mongo est ouvert DANS la
    fonction car un client ne se sérialise pas pour être envoyé aux workers.
    """
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection = db[COLLECTION_NAME]

    operations = []
    total_written = 0

    for row in partition:
        doc = row.asDict(recursive=True)  # Row Spark -> dict Python
        arxiv_id = doc.get("arxiv_id")
        if not arxiv_id:
            continue  # une notice sans identifiant est inutilisable : on l'ignore
        doc["_id"] = arxiv_id  # _id = arxiv_id (contrat du schéma, plan §4.1)
        primary_cat = doc.get("primary_category", "cs.CL")

        # UPSERT = "insère si absent, met à jour si présent" : relancer le chargement ne
        # crée aucun doublon (rechargement IDEMPOTENT, DoD de S1-11).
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
            # ordered=False : plus rapide, et une erreur sur un document n'arrête pas le lot
            collection.bulk_write(operations, ordered=False)
            total_written += len(operations)
            operations = []

    if operations:  # dernier lot, plus petit que BATCH_SIZE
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
        .config("spark.hadoop.dfs.replication", "2") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet(HDFS_PARQUET_PATH)  # Parquet enrichi (avec top_keywords)
    total_hdfs = df.count()
    print(f"    Notices lues depuis HDFS : {total_hdfs}")

    print("\n>>> [2/4] Écriture distribuée vers MongoDB (mongos:27017)...")
    # Chaque worker écrit ses partitions en parallèle ; collect() ne ramène que de petits
    # entiers (un compteur par partition), jamais les données.
    counts = df.rdd.mapPartitions(write_partition_to_mongo).collect()
    total_exported = sum(counts)
    print(f"    Notices envoyées : {total_exported}")
    spark.stop()

    print("\n>>> [3/4] Création des index NoSQL dans MongoDB...")
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    col = db[COLLECTION_NAME]

    # Index textuel pondéré : un mot du titre pèse 3 fois un mot du résumé.
    # Alimente le mode "text" de l'API ($text + textScore).
    col.create_index(
        [("title", "text"), ("abstract", "text")],
        weights={"title": 3, "abstract": 1},
        name="idx_text_search"
    )
    # Index de filtrage (par année et catégorie) : accélère les filtres year / category.
    col.create_index([("published_year", 1), ("primary_category", 1)], name="idx_year_cat")

    # Contrôle d'intégrité : le nombre de documents Mongo doit égaler le nombre lu dans HDFS
    print("\n>>> [4/4] Vérification finale...")
    mongo_count = col.count_documents({})
    print(f"    Nombre de notices dans MongoDB : {mongo_count} / {total_hdfs}")

    sample = col.find_one({}, {"_id": 1, "title": 1, "top_keywords": 1})
    print(f"    Exemple inséré : {sample}")
    client.close()

    print(f"\n[SUCCÈS] Export terminé en {round(time.time() - start_time, 2)} s !")

if __name__ == "__main__":
    main()
