# Lance TOUT l'environnement (S1-03 DoD : "un seul script lance l'environnement")
# Usage : powershell -ExecutionPolicy Bypass -File scripts/up.ps1
$ErrorActionPreference = "Stop"
Set-Location (Split-Path $PSScriptRoot -Parent)
docker compose up -d
Start-Sleep 15
function Mongo($c, $port, $js) { docker exec $c mongosh --quiet --port $port --eval $js }
Mongo mongo-config 27019 'try{rs.status().ok}catch(e){rs.initiate({_id:"cfgrs",configsvr:true,members:[{_id:0,host:"mongo-config:27019"}]})}'
Mongo mongo-shard01 27018 'try{rs.status().ok}catch(e){rs.initiate({_id:"shard01rs",members:[{_id:0,host:"mongo-shard01:27018"}]})}'
Mongo mongo-shard02 27018 'try{rs.status().ok}catch(e){rs.initiate({_id:"shard02rs",members:[{_id:0,host:"mongo-shard02:27018"}]})}'
Start-Sleep 10
Get-Content src/nosql/init_sharding.js -Raw | docker exec -i mongos mongosh --quiet
Write-Host "`n== HDFS UI : http://localhost:9870 | Spark UI : http://localhost:8080 | Mongo : localhost:27017 =="
