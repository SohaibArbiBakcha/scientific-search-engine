#!/usr/bin/env bash
# Test de panne d'un DataNode HDFS (preuve pour le rapport).
# QUOI : arrête datanode1, relit le fichier brut, mesure le délai de détection et de re-réplication, redémarre le noeud.
# POURQUOI : montrer que la réplication 2 protège la donnée et que le NameNode répare seul.
# LIMITES CONNUES (voir docs/hdfs_datanode_failure.md) : (1) `hdfs dfs -cat | wc -c` compte aussi les avertissements du client
# sur stdout ; la preuve d'integrite utilise `hdfs dfs -get` + md5sum. (2) fsck liste encore le noeud mort pendant ~2 min apres
# sa detection : la re-replication est terminee quand plus aucun bloc ne cite son adresse. Ces deux points ont ete releves a la main.
# Usage : bash scripts/test_datanode_failure.sh > docs/hdfs_datanode_failure_raw.log
export MSYS_NO_PATHCONV=1
RAW=/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl
VICTIM=${1:-datanode1}
ts() { date -u +%H:%M:%S; }
now() { date +%s; }
live() { docker exec namenode hdfs dfsadmin -report 2>/dev/null | grep -m1 "Live datanodes" | sed 's/.*(\([0-9]*\)).*/\1/'; }
blocks() { docker exec namenode hdfs fsck $RAW -files -blocks -locations 2>/dev/null | grep -E "^[0-9]+\. BP" | sed 's/DatanodeInfoWithStorage\[//g; s/,DS-[0-9a-f-]*,DISK\]//g; s/BP-[0-9-]*://'; }
summary() { docker exec namenode hdfs fsck "$1" 2>/dev/null | grep -E "Status|Number of data-nodes|Under-replicated blocks|Missing blocks|Corrupt blocks|Missing replicas"; }
echo "[$(ts)] ETAT INITIAL : live datanodes = $(live)"; blocks; summary $RAW
T0=$(now); echo "[$(ts)] T0 : docker stop $VICTIM"; docker stop $VICTIM >/dev/null
echo "[$(ts)] (a) lecture immediate du fichier brut"
S=$(now); BYTES=$(docker exec namenode hdfs dfs -cat $RAW 2>/dev/null | wc -c); E=$(now)
echo "[$(ts)] octets lus = $BYTES (attendu 82009559) en $((E-S)) s"
echo "[$(ts)] live datanodes juste apres l'arret = $(live) (le NameNode n'a pas encore detecte la panne)"
while [ "$(live)" != "2" ]; do sleep 5; done
T1=$(now); echo "[$(ts)] (b) NameNode : noeud declare mort -> live datanodes = 2 ; delai de detection = $((T1-T0)) s"
while true; do u=$(docker exec namenode hdfs fsck $RAW 2>/dev/null | grep "Under-replicated blocks" | grep -o "[0-9]* (" | head -1 | tr -d ' ('); [ "$u" = "0" ] && break; sleep 5; done
T2=$(now); echo "[$(ts)] re-replication terminee : fsck $RAW -> 0 sous-repliques ; delai depuis T0 = $((T2-T0)) s (depuis detection = $((T2-T1)) s)"
blocks; summary $RAW
echo "--- fsck / pendant la panne (les fichiers Parquet ont replication=3 : cible impossible avec 2 noeuds)"; summary /
echo "[$(ts)] relecture apres re-replication"; docker exec namenode hdfs dfs -cat $RAW | wc -c
T3=$(now); echo "[$(ts)] (c) docker start $VICTIM"; docker start $VICTIM >/dev/null
while [ "$(live)" != "3" ]; do sleep 3; done
T4=$(now); echo "[$(ts)] live datanodes = 3 ; delai de retour = $((T4-T3)) s"
sleep 20; blocks; summary $RAW; echo "--- fsck / apres retour"; summary /
echo "[$(ts)] FIN"
