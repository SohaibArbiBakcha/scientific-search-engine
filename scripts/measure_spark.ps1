# Test d'idempotence (S2-03) et mesures Spark (S2-05).
# QUOI : compte les données, relance TOUT le pipeline, recompte, puis lance les benchmarks.
# POUR QUOI : prouver qu'une 2e exécution ne change aucun total, et produire les chiffres Spark.
# POURQUOI : les résultats sont écrits dans docs/ pour servir de preuve dans le rapport.
# Prérequis : le pipeline a déjà été exécuté une fois (scripts/run_pipeline.ps1).
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)

function Spark($script) {
    docker exec -u root spark-master sh -c "/opt/spark/bin/spark-submit --master spark://spark-master:7077 --conf spark.hadoop.dfs.replication=2 /opt/app/src/spark/$script 2>/dev/null"
    "code de sortie $script : $LASTEXITCODE"
}

$before = (("var d=db.getSiblingDB('scientific_papers'); print('notices=' + d.notices.countDocuments() + ' ; postings=' + d.postings.countDocuments())" |
    docker exec -i mongos mongosh --quiet) -join " ")
& powershell -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1 *> "$env:TEMP\pipeline_idem.log"
$pipelineExit = $LASTEXITCODE
$after = (("var d=db.getSiblingDB('scientific_papers'); print('notices=' + d.notices.countDocuments() + ' ; postings=' + d.postings.countDocuments())" |
    docker exec -i mongos mongosh --quiet) -join " ")

$report = @()
$report += "== Idempotence MongoDB =="
$report += "Avant la nouvelle exécution : $before"
$report += "Après la nouvelle exécution : $after"
$report += "Code de sortie du pipeline : $pipelineExit"
$report += "== test_idempotence.py =="
$report += Spark "test_idempotence.py"
$report += "== benchmark_csv_vs_parquet.py =="
$report += Spark "benchmark_csv_vs_parquet.py"
$report += "== mesures_spark.py =="
$report += Spark "mesures_spark.py"
$report | Out-File -Encoding utf8 docs/spark_measures.txt
$report
