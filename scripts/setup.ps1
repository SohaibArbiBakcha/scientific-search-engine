# Installation complète sur un environnement vierge (S2-09).
# QUOI      : vérifie les prérequis et les données, crée l'environnement Python, démarre le
#             cluster, attend HDFS, puis charge les 46 844 notices.
# POUR QUOI : "cloner, copier le jsonl, lancer UNE commande" sur n'importe quel PC.
# POURQUOI  : chaque étape s'arrête avec un message clair si elle échoue.
# Prérequis : Docker Desktop démarré, Python 3.10+, le fichier jsonl dans data/raw/.
#             Premier lancement : Internet requis (images Docker, paquets Python) ; ensuite hors-ligne
#             tant que les conteneurs ne sont pas supprimés.
# Usage     : powershell -ExecutionPolicy Bypass -File scripts/setup.ps1
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$start = Get-Date

function Step($label, $block) {
    Write-Host "`n=== $label ==="
    & $block
    if ($LASTEXITCODE -ne 0) { Write-Host "ECHEC : $label (code $LASTEXITCODE)"; exit 1 }
}

Step "1/6 Docker est-il démarré ?" { docker info --format "Docker {{.ServerVersion}}" }
Step "2/6 Environnement Python (.venv)" {
    if (-not (Test-Path .venv)) { python -m venv .venv }
    .\.venv\Scripts\python.exe -m pip install --quiet --disable-pip-version-check -r requirements.txt
}
Step "3/6 Vérification du corpus (sha256)" { .\.venv\Scripts\python.exe scripts/verify_data.py }
Step "4/6 Démarrage du cluster" { powershell -ExecutionPolicy Bypass -File scripts/up.ps1 }

Write-Host "`n=== Attente des 3 datanodes HDFS ==="
$ready = $false
foreach ($i in 1..30) {
    if ((docker exec namenode hdfs dfsadmin -report 2>$null) -match "Live datanodes \(3\)") { $ready = $true; break }
    Start-Sleep 5
}
if (-not $ready) { Write-Host "ECHEC : HDFS n'a pas 3 datanodes"; exit 1 }

Step "5/6 Pipeline complet" { powershell -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1 }
Step "6/6 Tests" { .\.venv\Scripts\python.exe -m pytest -q tests }

$minutes = [math]::Round(((Get-Date) - $start).TotalMinutes, 1)
Write-Host "`nInstallation terminée en $minutes minutes."
Write-Host "Lancer la recherche :  .\.venv\Scripts\python.exe -m uvicorn src.api.main:app --port 8000"
Write-Host "Puis ouvrir          :  http://127.0.0.1:8000"
