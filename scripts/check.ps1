# Validation S1-02 : HDFS, Spark, Mongo shardé
docker exec namenode hdfs dfsadmin -report | Select-String "Live datanodes"
(Invoke-WebRequest http://localhost:8080 -UseBasicParsing).Content | Select-String "Alive Workers.*?(\d+)" | ForEach-Object { $_.Matches[0].Value }
docker exec mongos mongosh --quiet --eval 'sh.status()' | Select-String "shard0|state"
