# Lance TOUT l'environnement (S1-03 DoD : "un seul script lance l'environnement")
# Usage : powershell -ExecutionPolicy Bypass -File scripts/up.ps1
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose up -d
Start-Sleep 10

# Les commandes sont envoyées par stdin : PowerShell supprime les guillemets des arguments natifs.
function Mongo($c, $port, $js) { $js | docker exec -i $c mongosh --quiet --port $port }
function InitRs($c, $port, $id, $extra) {
  Mongo $c $port "try { rs.status().ok } catch (e) { rs.initiate({_id: '$id', $extra members: [{_id: 0, host: '${c}:$port'}]}) }"
}
InitRs mongo-config  27019 cfgrs      "configsvr: true,"
InitRs mongo-shard01 27018 shard01rs  ""
InitRs mongo-shard02 27018 shard02rs  ""
Start-Sleep 10
docker compose restart mongos   # mongos s'arrête si le config server n'était pas prêt
Start-Sleep 10
Get-Content src/nosql/init_sharding.js -Raw | docker exec -i mongos mongosh --quiet
Write-Host "`n== HDFS UI : http://localhost:9870 | Spark UI : http://localhost:8080 | Mongo : localhost:27117 =="
