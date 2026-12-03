# Test de panne d'un DataNode HDFS (2 décembre 2026)

**Objet.** Vérifier qu'avec 3 DataNodes et une réplication de 2, la perte d'un nœud ne coupe pas la lecture du fichier brut et que le NameNode refait seul les copies manquantes, pour tous les fichiers HDFS.

**Cluster.** 1 NameNode, 3 DataNodes (datanode1 = 172.19.0.7, datanode2 = 172.19.0.8, datanode3 = 172.19.0.9), `dfs.replication = 2` (aussi appliqué aux fichiers écrits par Spark : `spark.hadoop.dfs.replication=2`, `fsck /` : réplication moyenne 2,0), blocs de 16 Mo, réglages de détection par défaut de Hadoop (`dfs.heartbeat.interval` = 3 s, `dfs.namenode.heartbeat.recheck-interval` = 300 000 ms, soit un nœud déclaré mort après 2 × 300 s + 10 × 3 s = 630 s).

**Fichier testé.** `/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl`, 82 009 559 octets, 5 blocs, MD5 `6d677b327e4a7f4f2c619cca42ec9fb3` (celui du fichier local).

**Panne simulée.** `docker stop datanode1`, qui porte 3 des 5 blocs du fichier brut (0, 1 et 3) et 17 copies de blocs au total sur HDFS.

**Méthode.** `scripts/test_datanode_failure.sh datanode1` (journal brut : `docs/hdfs_datanode_failure_script.log`, horaires UTC). L'intégrité se prouve par `hdfs dfs -get` suivi de `md5sum` : `hdfs dfs -cat` mélange des avertissements du client à sa sortie lorsqu'il essaie le nœud arrêté et fausserait le comptage d'octets. La re-réplication est terminée quand plus aucun bloc de HDFS ne cite l'adresse du nœud mort **et** que `fsck /` ne compte plus de bloc sous-répliqué : juste après la détection, `fsck` continue en effet de citer le nœud mort pendant plusieurs minutes.

## Chronologie mesurée

| Heure | Événement | Résultat |
|---|---|---|
| 21:00:04 | État initial | 3 DataNodes vivants ; `fsck /` : HEALTHY, 0 bloc sous-répliqué, réplication moyenne 2,0 |
| 21:00:09 | T0 : arrêt de datanode1 | |
| 21:00:10 → 21:01:12 | (a) lecture immédiate du fichier brut (`-get`) | Réussie : 82 009 559 octets, MD5 identique à l'original. 62 s, car le client essaie d'abord le nœud arrêté avant de lire la copie sur un autre nœud |
| 21:01:12 | Le NameNode ne sait pas encore | `dfsadmin -report` : 3 DataNodes vivants |
| 21:10:43 | (b) NameNode : datanode1 déclaré mort | `Live datanodes (2)` ; délai de détection : **634 s** (≈ 10 min 34 s) après T0, proche des 630 s théoriques |
| 21:10:46 → 21:13:06 | `fsck` cite encore 17 copies sur 172.19.0.7 | Vue périmée : le NameNode n'a pas encore retiré les emplacements du nœud mort |
| 21:13:12 → 21:13:24 | Les emplacements du nœud mort sont retirés ; 17 blocs sous-répliqués, puis 10, puis 4 | Les copies se refont sur datanode2 et datanode3 |
| 21:13:30 | Re-réplication terminée | 0 bloc sous-répliqué, plus aucune citation de 172.19.0.7 : **167 s après la détection** (801 s après T0) |
| 21:13:30 | `fsck /projet/raw` et `fsck /` | HEALTHY, 2 DataNodes, 0 sous-répliqué, 0 sur-répliqué, 0 manquant, 0 corrompu, réplication moyenne 2,0 |
| 21:13:35 | Relecture avec datanode1 toujours arrêté | 82 009 559 octets, MD5 identique, 2 s |
| 21:13:37 | (c) `docker start datanode1` | |
| 21:13:42 | datanode1 de retour | `Live datanodes (3)` ; **5 s** après le redémarrage |
| 21:14:00 | État final | `fsck /projet/raw` et `fsck /` : HEALTHY, 3 DataNodes, 0 sous-répliqué, 0 sur-répliqué, 0 manquant, 0 corrompu, réplication moyenne 2,0 |

## Emplacement des 5 blocs du fichier brut

| Bloc | Avant la panne | Pendant (après re-réplication) | Après le retour |
|---|---|---|---|
| 0 | datanode1, datanode3 | datanode3, datanode2 | datanode1, datanode2 |
| 1 | datanode3, datanode1 | datanode3, datanode2 | datanode1, datanode2 |
| 2 | datanode2, datanode3 | datanode2, datanode3 | datanode2, datanode3 |
| 3 | datanode2, datanode1 | datanode2, datanode3 | datanode1, datanode3 |
| 4 | datanode3, datanode2 | datanode3, datanode2 | datanode3, datanode2 |

Avant la panne : datanode1 porte 3 blocs, datanode2 3, datanode3 4. Après le retour : datanode1 3, datanode2 4, datanode3 3 (quand un nœud revient, le NameNode supprime une copie en trop ; la répartition reste valide sans équilibrage).

## Réplication des fichiers Spark

Les jobs Spark fixent `spark.hadoop.dfs.replication=2` dans chaque `SparkSession.builder` et dans les commandes `spark-submit` des scripts. Sans cela, le client Spark, qui n'a pas la configuration de `config/hadoop.env`, crée ses fichiers avec la réplication par défaut de Hadoop (3). Vérification : `fsck /projet -files` indique `replication=2` pour les 23 fichiers, y compris après un passage de `etl_parquet.py` et `tfidf_indexer.py` lancé sans l'option `--conf` (réglage du builder seul).

## Autres vérifications de la mise en place

- `hdfs dfsadmin -report` après l'ajout : 3 DataNodes vivants (datanode3 : hostname `datanode3`, 172.19.0.9).
- Équilibreur : `hdfs balancer -threshold 1` répond « The cluster is balanced » (occupation de 0,02 % sur datanode1 et datanode2, 0,01 % sur datanode3, écart inférieur au seuil minimal de 1 %), il ne déplace rien. Le rechargement du fichier brut par le pipeline (`hdfs dfs -put -f`) place ses 5 blocs sur les trois nœuds.
- Pipeline rejoué : 46 844 notices et 74 439 termes dans MongoDB, 10 tests réussis sur 10.
