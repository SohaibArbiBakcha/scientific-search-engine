#!/usr/bin/env bash
# Mesure des durees Spark : 3 executions de chaque job, durees affichees par les jobs eux-memes, mediane.
# QUOI : relance etl_parquet, tfidf_indexer, export_postings 3 fois et releve la duree que chaque job imprime.
# POURQUOI : meme methode que les chiffres du rapport (duree des jobs, hors lancement de spark-submit).
# Usage : bash scripts/measure_spark_runs.sh > docs/spark_timings_3datanodes.txt
export MSYS_NO_PATHCONV=1
for run in 1 2 3; do
  for job in spark/etl_parquet spark/tfidf_indexer spark/export_postings; do
    out=$(docker exec -u root spark-master sh -c "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/app/src/$job.py 2>&1")
    sec=$(echo "$out" | grep -aoE "en [0-9.]+ s" | tail -1 | grep -oE "[0-9.]+")
    echo "run=$run job=$(basename $job) duree_s=$sec"
  done
done
