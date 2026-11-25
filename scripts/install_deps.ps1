# Installe pymongo et numpy dans les conteneurs Spark (master + workers).
# QUOI : pip install dans chaque conteneur Spark.
# POUR QUOI : pymongo = mongo_upsert.py / export_postings.py écrivent dans Mongo DEPUIS les workers ;
#             numpy = requis par Spark MLlib (tfidf_indexer.py).
# POURQUOI : l'image apache/spark n'embarque pas pymongo ; le conteneur est jetable, donc
#            l'installation est refaite à chaque démarrage propre (idempotent, rapide si déjà fait).
foreach ($c in "spark-master", "spark-worker1", "spark-worker2") {
    docker exec -u root $c pip install --quiet pymongo==4.10.1 numpy
    Write-Host "pymongo + numpy OK sur $c"
}
