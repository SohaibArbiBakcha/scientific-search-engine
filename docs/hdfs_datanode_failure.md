# Test de panne d'un DataNode HDFS (2 décembre 2026)

**Objet.** Vérifier qu'avec 3 DataNodes et une réplication de 2, la perte d'un nœud ne coupe pas la lecture du fichier brut et que le NameNode refait seul les copies manquantes.

**Cluster.** 1 NameNode, 3 DataNodes (datanode1 = 172.19.0.7, datanode2 = 172.19.0.8, datanode3 = 172.19.0.9), `dfs.replication = 2`, blocs de 16 Mo, réglages de détection par défaut de Hadoop (`dfs.heartbeat.interval` = 3 s, `dfs.namenode.heartbeat.recheck-interval` = 300 000 ms, soit un nœud déclaré mort après 2 × 300 s + 10 × 3 s = 630 s).

**Fichier testé.** `/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl`, 82 009 559 octets, 5 blocs, MD5 local `6d677b327e4a7f4f2c619cca42ec9fb3`.

**Panne simulée.** `docker stop datanode1`. datanode1 porte 4 des 5 blocs du fichier brut (0, 1, 3 et 4).

Les horaires sont en UTC. Le script `scripts/test_datanode_failure.sh` a déroulé le début du test ; son journal brut est `docs/hdfs_datanode_failure_script.log`. Deux mesures du script se sont révélées fausses et ont été refaites à la main (voir « Corrections de mesure »).

## Chronologie mesurée

| Heure | Événement | Résultat |
|---|---|---|
| 19:45:34 | État initial | 3 DataNodes vivants, `fsck /projet/raw` : HEALTHY, 0 bloc sous-répliqué, 0 manquant, 0 corrompu |
| 19:45:38 | T0 : arrêt de datanode1 | |
| 19:45:39 → 19:46:50 | (a) lecture immédiate du fichier brut | Lecture réussie en 71 s (le client essaie d'abord datanode1, échoue en `NoRouteToHostException`, puis lit la copie sur datanode3) |
| 19:46:50 | Le NameNode ne sait pas encore | `dfsadmin -report` : 3 DataNodes vivants |
| 19:48:48 → 19:48:54 | Lecture par `hdfs dfs -get` (toujours avant détection) | 82 009 559 octets, MD5 identique à l'original (`6d677b32…ca42ec9fb3`), 6 s |
| 19:56:09 | (b) NameNode : datanode1 déclaré mort | `Live datanodes (2)`, `Dead datanodes (1)` ; délai de détection : **631 s** (≈ 10 min 31 s) après T0, conforme aux 630 s théoriques |
| 19:56:10 → 19:57:59 | `fsck` liste encore 172.19.0.7 dans les emplacements des blocs | Vue périmée : les blocs de datanode1 sont encore comptés (voir ci-dessous) |
| 19:58:16 | Re-réplication terminée | Les 5 blocs du fichier brut sont sur datanode2 et datanode3 (`Live_repl=2`), plus aucun ne cite 172.19.0.7. Terminée entre 19:57:59 et 19:58:16, soit 110 à 127 s après la détection (relevés toutes les 15 à 18 s) |
| 19:58:43 | Lecture avec datanode1 toujours arrêté, après re-réplication | `hdfs dfs -get` : 82 009 559 octets, MD5 identique ; `hdfs dfs -cat \| wc -c` : 82 009 559 octets (aucun avertissement) |
| 19:58:43 | `fsck /projet/raw` | HEALTHY, 2 DataNodes, 0 sous-répliqué, 0 manquant, 0 corrompu |
| 19:58:49 | (c) `docker start datanode1` | |
| 19:58:54 | datanode1 de retour | `Live datanodes (3)` ; **5 s** après le redémarrage |
| 19:59:01 → 20:01:08 | Suivi de `fsck /` toutes les 12 s | 0 bloc sous-répliqué, 0 sur-répliqué, 0 manquant, 0 corrompu, 3 DataNodes, HEALTHY |

## Emplacement des 5 blocs du fichier brut

| Bloc | Avant la panne | Pendant (après re-réplication) | Après le retour |
|---|---|---|---|
| 0 | datanode1, datanode3 | datanode2, datanode3 | datanode3, datanode1 |
| 1 | datanode3, datanode1 | datanode2, datanode3 | datanode3, datanode1 |
| 2 | datanode3, datanode2 | datanode3, datanode2 | datanode3, datanode2 |
| 3 | datanode1, datanode2 | datanode2, datanode3 | datanode1, datanode3 |
| 4 | datanode2, datanode1 | datanode2, datanode3 | datanode1, datanode3 |

Avant la panne : datanode1 porte 4 blocs, datanode2 3, datanode3 3. Après le retour : datanode1 4, datanode2 1, datanode3 5 (le NameNode supprime au hasard la copie en trop quand le nœud revient ; la répartition reste valide, sans équilibrage).

## Corrections de mesure

1. **Octets lus.** La première lecture a affiché 82 012 398 octets au lieu de 82 009 559. L'écart vient des avertissements du client Hadoop (`NoRouteToHostException`, 33 premières lignes) écrits sur la sortie standard pendant que le client essayait le nœud arrêté, pas d'une corruption. Preuve : `hdfs dfs -get` vers un fichier donne 82 009 559 octets et le même MD5 que l'original.
2. **Re-réplication.** Le script a écrit « re-réplication terminée » une seconde après la détection, parce que `fsck` n'affichait aucun bloc sous-répliqué. C'était une vue périmée : l'emplacement des blocs citait encore le nœud mort. Le critère retenu ici est « plus aucun bloc ne cite 172.19.0.7 », relevé à la main. Le script a été interrompu avant le redémarrage de datanode1 afin de pouvoir mesurer ce délai ; le redémarrage et le suivi ont été faits à la main.

## Constat sur la réplication des fichiers Spark (corrigé)

Pendant la panne, `fsck /` indique HEALTHY mais **20 blocs sous-répliqués (80 %)**. Ils venaient de l'ancien réglage : le client Spark n'avait pas la configuration de `config/hadoop.env` et créait ses fichiers (Parquet et dérivés) avec la réplication par défaut de Hadoop, **3** (vérifié : `replication=3` sur `/projet/processed/arxiv_parquet/...`). Avec 2 DataNodes vivants, la cible de 3 copies était impossible ; ces blocs sont redevenus conformes au retour de datanode1. Le fichier brut, déposé par `hdfs dfs -put` depuis le NameNode, suivait déjà `dfs.replication = 2`.

**Correction (2 décembre 2026).** `spark.hadoop.dfs.replication=2` est maintenant fixé dans chaque `SparkSession.builder` (`src/spark/*.py`, `src/nosql/mongo_upsert.py`) et dans les commandes `spark-submit` (`scripts/run_pipeline.ps1`, `scripts/measure_spark.ps1`, `scripts/measure_spark_runs.sh`). Vérification : après un nouveau passage du pipeline, `fsck /projet -files` indique `replication=2` pour les 23 fichiers, et `fsck /` donne HEALTHY, 3 DataNodes, 0 bloc sous-répliqué, 0 sur-répliqué, 0 manquant, 0 corrompu, **Average block replication : 2.0**. Un second passage de `etl_parquet.py` et `tfidf_indexer.py` lancé sans l'option `--conf` (réglage du builder seul) a donné le même résultat, sans `setrep` : la correction vient bien du code Spark. (`hdfs dfs -setrep -w 2 /projet` a aussi été exécuté une fois, par précaution.)

**Limite.** Le test de panne ci-dessus a été exécuté avant cette correction, avec des fichiers Parquet à 3 copies. Il n'a pas été rejoué ; avec des fichiers à 2 copies, les 20 blocs sous-répliqués n'apparaîtraient pas pendant la panne, puisque la cible de 2 copies reste atteignable avec 2 nœuds vivants.

## Autres vérifications de la mise en place

- `hdfs dfsadmin -report` après l'ajout : 3 DataNodes vivants (datanode3 : hostname `datanode3`, 172.19.0.9).
- Au démarrage, 12 blocs sous-répliqués (fichiers Parquet à cible 3 écrits quand il n'y avait que 2 nœuds) sont passés à 0 dès que datanode3 a rejoint le cluster.
- Équilibreur : `hdfs balancer -threshold 1` répond « The cluster is balanced » (occupation de 0,02 % sur datanode1 et datanode2, 0,01 % sur datanode3, écart inférieur au seuil minimal de 1 %), il ne déplace rien. Le rechargement du fichier brut par le pipeline (`hdfs dfs -put -f`) a placé ses 5 blocs sur les trois nœuds.
- Pipeline rejoué (avant et après la correction de réplication) : 46 844 notices et 74 439 termes dans MongoDB, 10 tests réussis sur 10.
