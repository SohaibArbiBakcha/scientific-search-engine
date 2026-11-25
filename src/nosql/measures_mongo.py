"""
Mesures NoSQL : explain("executionStats"), distribution des shards, taille des index.
Rôle : Ingénieur B (NoSQL & DevOps) - Tâche S2-04.

QUOI    : (1) compare une requête filtrée AVEC et SANS index (hint $natural = scan complet),
          (2) mesure la recherche texte, (3) liste la répartition des documents entre les
          shards et la taille des index.
POUR QUOI : produire les chiffres du rapport : durée, documents examinés vs retournés.
POURQUOI  : un index se justifie par un ratio "examinés / retournés" proche de 1 ; sans index
            Mongo examine toute la collection (46 844 documents).

Usage :   python src/nosql/measures_mongo.py     (écrit docs/measures_mongo.md)
"""
import statistics
import time

from pymongo import MongoClient

MONGO_URI = "mongodb://localhost:27117"  # mongos publié par docker-compose
OUT = "docs/measures_mongo.md"


def stats(cursor_factory):
    """Exécute explain("executionStats") et retourne (ms_serveur, examinés, retournés, plan)."""
    ex = cursor_factory().explain()
    es = ex["executionStats"]
    plan = ex.get("queryPlanner", {}).get("winningPlan", {})
    # Sur un cluster shardé le plan est dans plan["shards"][i]["winningPlan"] ; on résume.
    stage = plan.get("stage") or ",".join(
        s["winningPlan"].get("inputStage", s["winningPlan"]).get("stage", "?")
        for s in plan.get("shards", []))
    return es["executionTimeMillis"], es["totalDocsExamined"], es["nReturned"], stage


def median_ms(fn, n=5):
    """Médiane de n exécutions mesurées côté client (ms)."""
    times = []
    for _ in range(n):
        t0 = time.perf_counter()
        fn()
        times.append((time.perf_counter() - t0) * 1000)
    return round(statistics.median(times), 1)


def main():
    col = MongoClient(MONGO_URI)["scientific_papers"]["notices"]
    total = col.count_documents({})
    rows = []
    flt = {"published_year": 2024, "primary_category": "cs.CL"}

    # (1) Filtre année + catégorie : index composé vs scan complet
    with_idx = stats(lambda: col.find(flt).hint("idx_year_cat"))
    no_idx = stats(lambda: col.find(flt).hint({"$natural": 1}))
    rows.append(("Filtre année=2024 + catégorie=cs.CL, AVEC idx_year_cat", *with_idx,
                 median_ms(lambda: list(col.find(flt).hint("idx_year_cat")))))
    rows.append(("Même filtre, SANS index (scan complet)", *no_idx,
                 median_ms(lambda: list(col.find(flt).hint({"$natural": 1})))))

    # (2) Recherche texte pondérée
    txt = {"$text": {"$search": "attention mechanism"}}
    rows.append(("Recherche texte 'attention mechanism' (idx_text_search)",
                 *stats(lambda: col.find(txt)),
                 median_ms(lambda: list(col.find(txt).limit(5)))))

    # (3) Distribution entre shards et tailles d'index
    cs = col.database.command("collStats", "notices")
    dist = ["| Shard | Documents | Taille (Mo) |", "|---|---:|---:|"]
    for name, s in sorted(cs.get("shards", {}).items()):
        dist.append(f"| {name} | {s['count']} | {s['size'] / 1e6:.1f} |")
    idx = ["| Index | Taille (Mo) |", "|---|---:|"]
    for name, size in sorted(cs.get("indexSizes", {}).items()):
        idx.append(f"| {name} | {size / 1e6:.1f} |")

    lines = ["# Mesures NoSQL (S2-04)", "",
             f"Collection `scientific_papers.notices` : {total} documents.", "",
             "## explain(\"executionStats\")", "",
             "| Requête | Durée serveur (ms) | Docs examinés | Docs retournés | Plan | Médiane client x5 (ms) |",
             "|---|---:|---:|---:|---|---:|"]
    lines += [f"| {r[0]} | {r[1]} | {r[2]} | {r[3]} | {r[4]} | {r[5]} |" for r in rows]
    lines += ["", "## Distribution des documents entre les shards", ""] + dist
    lines += ["", "## Taille des index", ""] + idx
    with open(OUT, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print("\n".join(lines))
    print(f"\nÉcrit dans {OUT}")


if __name__ == "__main__":
    main()
