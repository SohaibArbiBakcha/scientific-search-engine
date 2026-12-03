#!/usr/bin/env bash
# Test de panne d'un DataNode HDFS (preuve pour le rapport).
# QUOI : arrete un DataNode, relit le fichier brut (somme MD5), mesure le delai de detection, le delai de re-replication
#        (de TOUS les fichiers HDFS), redemarre le noeud et verifie le retour a l'etat sain.
# POURQUOI : montrer que la replication 2 protege la donnee et que le NameNode repare seul.
# Choix de mesure : l'integrite se prouve avec `hdfs dfs -get` + md5sum (les avertissements du client pollueraient `-cat`) ;
# la re-replication est terminee quand plus aucun bloc ne cite l'adresse du noeud mort ET qu'il n'y a plus de bloc sous-replique.
# Usage : bash scripts/test_datanode_failure.sh [datanodeN] > docs/hdfs_datanode_failure_script.log
export MSYS_NO_PATHCONV=1
RAW=/projet/raw/arxiv_cs.CL_2023-01_2025-06.jsonl
VICTIM=${1:-datanode1}
EXPECT_MD5=${EXPECT_MD5:-6d677b327e4a7f4f2c619cca42ec9fb3}
ts() { date -u +%H:%M:%S; }
now() { date +%s; }
nn() { docker exec namenode "$@" 2>/dev/null; }
live() { nn hdfs dfsadmin -report | grep -m1 "Live datanodes" | sed 's/.*(\([0-9]*\)).*/\1/'; }
ipof() { nn hdfs dfsadmin -report | grep -E "^Name:" | grep "($1\." | sed 's/Name: \([0-9.]*\):.*/\1/'; }
blocks() { nn hdfs fsck $RAW -files -blocks -locations | grep -E "^[0-9]+\. BP" | sed 's/DatanodeInfoWithStorage\[//g; s/,DS-[0-9a-f-]*,DISK\]//g; s/BP-[0-9-]*://'; }
summary() { nn hdfs fsck "$1" | grep -E "Status|Number of data-nodes|Under-replicated blocks|Over-replicated blocks|Average block replication|Missing blocks|Corrupt blocks"; }
under_all() { nn hdfs fsck / | grep "Under-replicated blocks" | grep -o "[0-9]* (" | head -1 | tr -d ' ('; }
refs_dead() { nn hdfs fsck / -files -blocks -locations | grep -c "$1:9866"; }
readcheck() {  # -get puis taille et MD5
  S=$(now); nn sh -c "rm -f /tmp/got.jsonl; hdfs dfs -get $RAW /tmp/got.jsonl >/dev/null 2>&1; echo rc=\$?; wc -c < /tmp/got.jsonl; md5sum < /tmp/got.jsonl"; E=$(now)
  echo "   duree de lecture = $((E-S)) s ; MD5 attendu = $EXPECT_MD5"; }
VIP=$(ipof $VICTIM)
echo "[$(ts)] ETAT INITIAL : live datanodes = $(live) ; victime = $VICTIM ($VIP)"; blocks; summary /
echo "   blocs de $RAW cites sur $VIP : $(blocks | grep -c $VIP)"
T0=$(now); echo "[$(ts)] T0 : docker stop $VICTIM"; docker stop $VICTIM >/dev/null
echo "[$(ts)] (a) lecture immediate du fichier brut"; readcheck
echo "[$(ts)] live datanodes apres cette lecture = $(live) (panne pas encore detectee)"
while [ "$(live)" != "2" ]; do sleep 3; done
T1=$(now); echo "[$(ts)] (b) NameNode : noeud declare mort -> live datanodes = 2 ; delai de detection = $((T1-T0)) s"
while true; do r=$(refs_dead $VIP); u=$(under_all); [ "$r" = "0" ] && [ "$u" = "0" ] && break; echo "   [$(ts)] blocs citant $VIP : $r ; sous-repliques : $u"; sleep 3; done
T2=$(now); echo "[$(ts)] re-replication terminee : plus aucun bloc ne cite $VIP, 0 sous-replique ; delai depuis detection = $((T2-T1)) s (depuis T0 = $((T2-T0)) s)"
blocks; echo "--- fsck $RAW"; summary $RAW; echo "--- fsck /"; summary /
echo "[$(ts)] relecture apres re-replication (noeud toujours arrete)"; readcheck
T3=$(now); echo "[$(ts)] (c) docker start $VICTIM"; docker start $VICTIM >/dev/null
while [ "$(live)" != "3" ]; do sleep 2; done
T4=$(now); echo "[$(ts)] live datanodes = 3 ; delai de retour = $((T4-T3)) s"
for i in $(seq 1 20); do u=$(under_all); o=$(nn hdfs fsck / | grep "Over-replicated blocks" | grep -o "[0-9]* (" | head -1 | tr -d ' ('); [ "$u" = "0" ] && [ "$o" = "0" ] && break; sleep 5; done
sleep 15; echo "[$(ts)] etat final"; blocks; echo "--- fsck $RAW"; summary $RAW; echo "--- fsck /"; summary /
echo "[$(ts)] FIN"
