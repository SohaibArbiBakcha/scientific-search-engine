"""
Démonstration de panne (chaos engineering) : arrêt d'un shard MongoDB pendant la recherche.
Rôle : Ingénieur B (NoSQL & DevOps) - Tâche S2-08.

QUOI    : envoie des requêtes en continu à mongos, arrête le conteneur mongo-shard01
          (docker stop) en plein milieu, observe ce qui échoue, puis le redémarre.
POUR QUOI : montrer au jury le comportement réel du cluster face à la perte d'un nœud.
POURQUOI  : "répartir n'est pas répliquer". Le sharding répartit les données (capacité,
            performance) mais chaque shard n'a ici qu'UN exemplaire : sans réplica, les
            données du shard arrêté sont indisponibles. Seul un replica set apporterait la
            haute disponibilité. Deux types de requêtes le montrent :
              - requête "scatter-gather" ($text : interroge TOUS les shards) -> échoue ;
              - lecture ciblée par clé de sharding (catégorie + id) -> ne réussit que si la
                notice vit sur le shard encore vivant.

Usage (cluster démarré, données chargées) :
    python src/eval/chaos_test.py            # journal dans docs/chaos_log.txt
Prérequis : pip install pymongo ; mongos publié sur localhost:27117 ; docker CLI.
"""
import subprocess
import sys
import time
from datetime import datetime

from pymongo import MongoClient
from pymongo.errors import PyMongoError

MONGO_URI = "mongodb://localhost:27117"  # mongos publié par docker-compose
SHARD_CONTAINER = "mongo-shard01"
QUERIES = ["attention mechanism", "machine translation", "language model",
           "speech recognition", "question answering", "sentiment analysis"]
LOG_PATH = "docs/chaos_log.txt"
_log_lines = []


def log(msg):
    """Affiche et mémorise une ligne horodatée (le journal sert de preuve dans le rapport)."""
    line = f"[{datetime.now().strftime('%H:%M:%S')}] {msg}"
    print(line)
    _log_lines.append(line)


def docker(action):
    """Lance `docker stop|start <shard>` ; capture la sortie."""
    subprocess.run(["docker", action, SHARD_CONTAINER], check=True, capture_output=True)


def text_query(col, q):
    """Requête $text : doit contacter TOUS les shards (scatter-gather)."""
    t0 = time.perf_counter()
    try:
        n = len(list(col.find({"$text": {"$search": q}}, {"_id": 1}).limit(5).max_time_ms(4000)))
        return True, n, (time.perf_counter() - t0) * 1000, ""
    except PyMongoError as e:
        return False, 0, (time.perf_counter() - t0) * 1000, type(e).__name__


def targeted_lookups(col, keys):
    """Lecture ciblée : la clé de sharding complète désigne UN seul shard (pas de scatter)."""
    ok = 0
    for cat, arxiv_id in keys:
        try:
            if col.find_one({"primary_category": cat, "arxiv_id": arxiv_id}, {"_id": 1},
                            max_time_ms=3000):
                ok += 1
        except PyMongoError:
            pass
    return ok


def phase(col, name, keys, rounds=2):
    """Exécute une phase de mesure et retourne (requêtes_ok, requêtes_total)."""
    log(f"--- {name} ---")
    ok_total = total = 0
    for _ in range(rounds):
        for q in QUERIES:
            ok, n, ms, err = text_query(col, q)
            total += 1
            ok_total += ok
            log(f"$text '{q}': {'OK ' + str(n) + ' résultats' if ok else 'ECHEC ' + err} ({ms:.0f} ms)")
    t_ok = targeted_lookups(col, keys)
    log(f"Lectures ciblées par clé de sharding : {t_ok}/{len(keys)} réussies")
    return ok_total, total, t_ok, len(keys)


def main():
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=4000, socketTimeoutMS=6000)
    col = client["scientific_papers"]["notices"]
    # Échantillon de 40 clés (catégorie, id) tirées AVANT la panne pour les relire pendant.
    keys = [(d["primary_category"], d["arxiv_id"]) for d in
            col.aggregate([{"$sample": {"size": 40}}, {"$project": {"primary_category": 1, "arxiv_id": 1}}])]
    results = {}
    try:
        results["avant"] = phase(col, "1. AVANT panne (cluster sain)", keys)
        log(f">>> docker stop {SHARD_CONTAINER}  (panne brutale du shard 1, pas de réplica)")
        docker("stop")
        time.sleep(2)
        results["pendant"] = phase(col, "2. PENDANT la panne", keys)
    finally:
        log(f">>> docker start {SHARD_CONTAINER}  (retour du shard)")
        docker("start")
        time.sleep(15)  # laisse le shard redevenir primaire et mongos le redécouvrir
    results["après"] = phase(col, "3. APRÈS redémarrage", keys)

    log("=== RÉSUMÉ ===")
    for name, (ok, tot, t_ok, t_tot) in results.items():
        log(f"{name:8s}: $text {ok}/{tot} OK | lectures ciblées {t_ok}/{t_tot} OK")
    log("Conclusion : répartir n'est pas répliquer. Pendant la panne, la recherche $text "
        "(qui interroge les 2 shards) échoue et seules les notices du shard vivant restent "
        "lisibles. Un replica set par shard serait nécessaire pour la haute disponibilité.")
    with open(LOG_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(_log_lines) + "\n")
    log(f"Journal écrit dans {LOG_PATH}")


if __name__ == "__main__":
    sys.exit(main())
