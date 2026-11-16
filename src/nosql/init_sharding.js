// Exécuté via mongosh sur le conteneur mongos (voir scripts/up.ps1)
// Les replica sets (cfgrs, shard01rs, shard02rs) sont initialisés par le script up avant ce fichier.
sh.addShard("shard01rs/mongo-shard01:27018");
sh.addShard("shard02rs/mongo-shard02:27018");
sh.enableSharding("scientific_papers");
// Clé de sharding : voir implementation_plan.md §4.2 (à valider en S1-11)
sh.shardCollection("scientific_papers.notices", { primary_category: "hashed", arxiv_id: 1 });
