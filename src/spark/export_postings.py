"""
Export de l'index inversé (postings) et des poids IDF : Spark -> MongoDB.
Rôle : Ingénieur B (NoSQL & DevOps) - Tâche S1-14.

QUOI    : calcule en Spark, avec le TOKENIZER PARTAGÉ (src/common/tokenizer.py), le TF-IDF de
          chaque (terme, notice), puis écrit dans MongoDB une collection `postings` :
              { _id: "attention", df: 4210, idf: 2.41,
                p: [ [arxiv_id, poids_normalisé, année, catégorie], ... ] }
          et une collection `tfidf_meta` (nombre de documents, taille du vocabulaire).
POUR QUOI : servir le mode `tfidf` de l'API directement depuis MongoDB, sans relancer Spark
            (DoD de S1-14). L'API lit les postings des termes de la requête et additionne.
POURQUOI  :
  - tokenizer partagé  -> l'index et la requête découpent le texte de la même façon ;
  - idf = ln((N+1)/(df+1)) : même formule que Spark MLlib IDF (cohérence avec tfidf_indexer.py) ;
  - le titre compte 3 fois (comme le poids 3 de l'index texte Mongo) : comparaison équitable ;
  - poids normalisés L2 par document -> le score est un cosinus, pas biaisé par la longueur ;
  - un document Mongo par TERME (~50 000) et non par couple (terme, notice) (~3 millions) :
    chargement beaucoup plus rapide et une seule lecture par terme de la requête.

Lancement :
    spark-submit --master spark://spark-master:7077 /opt/app/src/spark/export_postings.py
Prérequis : etl_parquet.py déjà exécuté (Parquet), pymongo installé sur les workers
            (scripts/install_deps.ps1), cluster Mongo initialisé (scripts/up.ps1).
"""
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, StringType
from pymongo import MongoClient, ReplaceOne

MONGO_URI = "mongodb://mongos:27017"
DB_NAME = "scientific_papers"
HDFS_PARQUET_PATH = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
TITLE_WEIGHT = 3      # un mot du titre compte 3 fois, comme dans l'index texte Mongo
BATCH_SIZE = 500      # termes par bulk_write


def tokenize_doc(title, abstract):
    """Tokens d'une notice : titre répété TITLE_WEIGHT fois + résumé (tokenizer partagé)."""
    from tokenizer import tokenize  # module envoyé aux workers par addPyFile (voir main)
    return tokenize(title) * TITLE_WEIGHT + tokenize(abstract)


def write_postings_partition(rows):
    """Écrit les postings d'une partition dans MongoDB (remplacement = idempotent)."""
    client = MongoClient(MONGO_URI)
    col = client[DB_NAME]["postings"]
    ops, written = [], 0
    for r in rows:
        # p = liste de [arxiv_id, poids, année, catégorie], triée par poids décroissant
        postings = sorted(
            ([e["arxiv_id"], round(e["w"], 6), e["y"], e["c"]] for e in r["entries"]),
            key=lambda x: -x[1],
        )
        doc = {"_id": r["term"], "df": r["df"], "idf": r["idf"], "p": postings}
        # ReplaceOne + upsert : relancer l'export écrase le terme, sans doublon
        ops.append(ReplaceOne({"_id": doc["_id"]}, doc, upsert=True))
        if len(ops) >= BATCH_SIZE:
            col.bulk_write(ops, ordered=False)
            written += len(ops)
            ops = []
    if ops:
        col.bulk_write(ops, ordered=False)
        written += len(ops)
    client.close()
    return [written]


def main():
    t0 = time.time()
    spark = SparkSession.builder.appName("Arxiv_Export_Postings") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .config("spark.hadoop.dfs.replication", "2").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    # Envoie le tokenizer partagé à tous les workers (même code que l'API).
    spark.sparkContext.addPyFile("/opt/app/src/common/tokenizer.py")

    print(">>> [1/5] Lecture du Parquet nettoyé...")
    df = spark.read.parquet(HDFS_PARQUET_PATH).select(
        "arxiv_id", "title_clean", "abstract_clean", "published_year", "primary_category")
    n_docs = df.count()
    print(f"    Notices : {n_docs}")

    print(">>> [2/5] Tokenisation distribuée + TF (terme, notice)...")
    tok = F.udf(tokenize_doc, ArrayType(StringType()))
    tf = (df.withColumn("tokens", tok("title_clean", "abstract_clean"))
            .select("arxiv_id", "published_year", "primary_category",
                    F.explode("tokens").alias("term"))
            .groupBy("arxiv_id", "published_year", "primary_category", "term")
            .agg(F.count("*").alias("tf")))

    print(">>> [3/5] IDF = ln((N+1)/(df+1)) et poids TF-IDF...")
    df_t = tf.groupBy("term").agg(F.count("*").alias("df"))
    idf = df_t.withColumn("idf", F.log((F.lit(n_docs) + 1) / (F.col("df") + 1)))
    w = tf.join(idf, "term").withColumn("raw_w", F.col("tf") * F.col("idf"))
    # Normalisation L2 par notice : poids = raw_w / ||vecteur de la notice||
    norm = w.groupBy("arxiv_id").agg(F.sqrt(F.sum(F.col("raw_w") ** 2)).alias("norm"))
    w = w.join(norm, "arxiv_id").withColumn("w", F.col("raw_w") / F.col("norm"))

    print(">>> [4/5] Regroupement par terme et écriture MongoDB...")
    by_term = (w.groupBy("term", "df", "idf")
                 .agg(F.collect_list(F.struct(
                     "arxiv_id", "w",
                     F.col("published_year").alias("y"),
                     F.col("primary_category").alias("c"))).alias("entries")))
    counts = by_term.rdd.mapPartitions(write_postings_partition).collect()
    n_terms = sum(counts)
    print(f"    Termes écrits : {n_terms}")
    spark.stop()

    print(">>> [5/5] Méta-données et contrôle...")
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    db["tfidf_meta"].replace_one(
        {"_id": "stats"},
        {"_id": "stats", "n_docs": n_docs, "vocab_size": n_terms,
         "idf_formula": "ln((N+1)/(df+1))", "title_weight": TITLE_WEIGHT},
        upsert=True)
    in_mongo = db["postings"].count_documents({})
    print(f"    postings dans Mongo : {in_mongo} / {n_terms}")
    client.close()
    print(f"\n[SUCCÈS] Export des postings terminé en {round(time.time() - t0, 1)} s")


if __name__ == "__main__":
    main()
