// Exécuté via mongosh sur le conteneur mongos (voir scripts/up.ps1)
// Les replica sets (cfgrs, shard01rs, shard02rs) sont initialisés par le script up avant ce fichier.
sh.addShard("shard01rs/mongo-shard01:27018");
sh.addShard("shard02rs/mongo-shard02:27018");
sh.enableSharding("scientific_papers");
// CLÉ DE SHARDING : { arxiv_id: "hashed" }
// Pourquoi pas { primary_category: "hashed", arxiv_id: 1 } (plan §4.2) ? Mesuré : 74 % des
// notices sont cs.CL, donc elles tombent toutes sur la même valeur de hachage => 93,4 % des
// documents sur un seul shard. Une clé à forte cardinalité (arxiv_id, unique) répartit ~50/50.
// Le loader (mongo_upsert.py) reste valide : son filtre d'upsert contient arxiv_id.
sh.shardCollection("scientific_papers.notices", { arxiv_id: "hashed" });
