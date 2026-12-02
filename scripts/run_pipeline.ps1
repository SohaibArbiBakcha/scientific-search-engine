# Pipeline complet : HDFS -> Spark ETL -> TF-IDF -> MongoDB -> postings.
# QUOI : enchaîne les 6 étapes du calcul hors-ligne dans les conteneurs.
# POUR QUOI : charger les 46 844 notices (S2-01) avec UNE commande, rejouable (idempotent).
# POURQUOI : chaque étape est idempotente (overwrite / upsert), donc on peut relancer sans risque.
# Prérequis : scripts/up.ps1 déjà exécuté, data/raw/*.jsonl présent (verify_data.py = OK).
# Usage : powershell -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)

$submit = "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2"

# Arrête le pipeline à la première étape en échec (PowerShell ne le fait pas pour les commandes docker).
function Run-Spark($script) {
    docker exec -u root spark-master sh -c "$submit $script"
    if ($LASTEXITCODE -ne 0) { throw "Échec de $script (code $LASTEXITCODE)" }
}
# Les scripts vivent dans ./src et ./data, montés dans /opt/app des conteneurs Spark.

Write-Host "== 0/6 Dépendances Python (pymongo) sur master + workers =="
& "$PSScriptRoot/install_deps.ps1"

Write-Host "== 1/6 Dépôt du JSONL dans HDFS (/projet/raw) =="
docker cp data/raw/arxiv_cs.CL_2023-01_2025-06.jsonl namenode:/tmp/arxiv.jsonl
docker exec namenode hdfs dfs -mkdir -p /projet/raw /projet/processed
docker exec namenode hdfs dfs -put -f /tmp/arxiv.jsonl /projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl
docker exec namenode hdfs dfs -ls -h /projet/raw

Write-Host "== 2/6 ETL : nettoyage + Parquet partitionné =="
Run-Spark "/opt/app/src/spark/etl_parquet.py"

Write-Host "== 3/6 TF-IDF MLlib : mots-clés par notice =="
Run-Spark "/opt/app/src/spark/tfidf_indexer.py"

Write-Host "== 4/6 Export vers MongoDB shardé (notices + index) =="
Run-Spark "/opt/app/src/nosql/mongo_upsert.py"

Write-Host "== 5/6 Export des postings TF-IDF (mode tfidf de l'API) =="
Run-Spark "/opt/app/src/spark/export_postings.py"

Write-Host "== 6/6 Répartition entre les 2 shards =="
"db.getSiblingDB('scientific_papers').notices.getShardDistribution()" | docker exec -i mongos mongosh --quiet
