"""
Pipeline Spark MLlib TF-IDF Distribué
Rôle : Ingénieur A (Data Science & BI) - Tâche S1-10 & S1-14.
Calcule l'empreinte sémantique (TF-IDF) sur le corpus Parquet sans aucun collect().
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf
from pyspark.sql.types import ArrayType, StringType
from pyspark.ml import Pipeline
from pyspark.ml.feature import Tokenizer, StopWordsRemover, CountVectorizer, IDF
import time

def main():
    start_time = time.time()
    print(">>> [1/5] Démarrage du Pipeline Spark MLlib TF-IDF...")

    spark = SparkSession.builder \
        .appName("Arxiv_TFIDF_Indexing") \
        .config("spark.hadoop.fs.defaultFS", "hdfs://namenode:8020") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    # 1. Lire les données Parquet générées à l'étape précédente
    parquet_path = "hdfs://namenode:8020/projet/processed/arxiv_parquet"
    print(f">>> [2/5] Lecture du Parquet depuis HDFS : {parquet_path}")
    df = spark.read.parquet(parquet_path)
    print(f"    Nombre d'articles à indexer : {df.count()}")

    # 2. Construction du Pipeline MLlib
    print(">>> [3/5] Configuration des étapes MLlib (Tokenizer -> StopWords -> TF -> IDF)...")
    
    # Étape A : Découpage du résumé en tokens (mots)
    tokenizer = Tokenizer(inputCol="abstract_clean", outputCol="raw_tokens")
    
    # Étape B : Suppression des stopwords anglais
    remover = StopWordsRemover(inputCol="raw_tokens", outputCol="filtered_tokens")
    
    # Étape C : Fréquence des termes (TF). On garde les 10 000 mots les plus discriminants
    cv = CountVectorizer(
        inputCol="filtered_tokens", 
        outputCol="tf_features", 
        vocabSize=10000, 
        minDF=3.0
    )
    
    # Étape D : Rareté globale (IDF)
    idf = IDF(inputCol="tf_features", outputCol="tfidf_features")

    # Assemblage du pipeline
    pipeline = Pipeline(stages=[tokenizer, remover, cv, idf])

    print(">>> [4/5] Entraînement du modèle (fit) et calcul distribué (transform)...")
    model = pipeline.fit(df)
    tfidf_df = model.transform(df)

    # Récupérer le vocabulaire appris pour pouvoir extraire les mots lisibles
    vocab = model.stages[2].vocabulary
    print(f"    Taille effective du vocabulaire indexé : {len(vocab)} mots.")

    # 3. Fonction UDF distribuée pour extraire les Top 10 mots-clés les plus forts par article
    def extract_top_keywords(sparse_vector):
        if not sparse_vector:
            return []
        indices = sparse_vector.indices
        values = sparse_vector.values
        # Trier par score TF-IDF décroissant et prendre les 10 meilleurs
        top_indices = sorted(zip(indices, values), key=lambda x: x[1], reverse=True)[:10]
        return [vocab[idx] for idx, val in top_indices]

    extract_top_keywords_udf = udf(extract_top_keywords, ArrayType(StringType()))

    # Ajouter la colonne avec les 10 mots-clés
    result_df = tfidf_df.withColumn("top_keywords", extract_top_keywords_udf(col("tfidf_features")))

    # Afficher un aperçu de 3 articles avec leurs mots-clés extraits
    print("\n>>> Aperçu des mots-clés TF-IDF extraits :")
    result_df.select("arxiv_id", "title_clean", "top_keywords").show(3, truncate=80)

    # 4. Sauvegarder le résultat final enrichi dans HDFS
    output_path = "hdfs://namenode:8020/projet/processed/arxiv_tfidf_parquet"
    print(f">>> [5/5] Sauvegarde du dataset enrichi vers : {output_path}")
    
    # On conserve les colonnes utiles pour MongoDB et l'API
    final_df = result_df.select(
        "arxiv_id",
        "title",
        "abstract",
        "authors",
        "primary_category",
        "categories",
        "published",
        "published_year",
        "abs_url",
        "top_keywords"
    )

    final_df.write \
        .mode("overwrite") \
        .partitionBy("published_year") \
        .parquet(output_path)

    duration = round(time.time() - start_time, 2)
    print(f"\n[SUCCÈS] Indexation TF-IDF achevée en {duration} secondes !")
    print("Le jeu de données enrichi avec mots-clés sémantiques est prêt pour MongoDB.")

    spark.stop()

if __name__ == "__main__":
    main()