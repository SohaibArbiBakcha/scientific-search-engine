"""
Constitution du pool de jugements à l'aveugle (tâche S2-02).

QUOI      : pour chacune des 20 requêtes, prend le top 5 des deux moteurs, dédoublonne,
            mélange, et crée un fichier de notation par juge (A, B, C).
POUR QUOI : juger la pertinence sans savoir quel moteur a trouvé l'article.
POURQUOI  : le moteur et le rang sont gardés à part (pool_key.json) pour ne pas biaiser les
            juges. Le mélange utilise une graine fixe : le pool est reproductible.

Usage : python -m src.eval.pool_judgments      (Mongo démarré et chargé)
Chaque juge remplit la colonne "pertinent" (1 ou 0) de eval/judgments_<juge>.csv.
N'écrase jamais un fichier de notation existant.
"""
import csv
import json
import random
from pathlib import Path

from fastapi.testclient import TestClient

from src.api.main import app

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "eval"
JUDGES = ("A", "B", "C")


def main():
    data = json.loads((ROOT / "src/eval/queries.json").read_text(encoding="utf-8"))
    OUT.mkdir(exist_ok=True)
    existing = [j for j in JUDGES if (OUT / f"judgments_{j}.csv").exists()]
    if existing:
        raise SystemExit(f"Fichiers de notation déjà présents ({existing}) : rien n'a été modifié.")
    rng = random.Random(8)
    key, rows = {}, []
    with TestClient(app) as client:
        for q in data["queries"]:
            params = {"q": q["q"]}
            params.update({k: v for k, v in q["filters"].items() if v is not None})
            pool = set()
            key[q["id"]] = {}
            for mode in ("text", "tfidf"):
                response = client.get("/search", params={**params, "mode": mode})
                response.raise_for_status()
                ids = [h["arxiv_id"] for h in response.json()["hits"]]
                key[q["id"]][mode] = ids  # rang conservé, caché aux juges
                pool.update(ids)
            shuffled = sorted(pool)
            rng.shuffle(shuffled)
            for arxiv_id in shuffled:
                notice = client.get(f"/notice/{arxiv_id}").json()
                rows.append([q["id"], q["q"], q["relevance_criterion"], arxiv_id,
                             notice["title"], notice["abstract"], ""])
    (OUT / "pool_key.json").write_text(json.dumps(key, indent=1), encoding="utf-8")
    for judge in JUDGES:
        # utf-8-sig + point-virgule : ouverture directe dans Excel en français
        with open(OUT / f"judgments_{judge}.csv", "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f, delimiter=";")
            writer.writerow(["query_id", "requete", "critere", "arxiv_id", "titre", "resume", "pertinent"])
            writer.writerows(rows)
    print(f"{len(rows)} notices à juger par personne, dans {OUT}")


if __name__ == "__main__":
    main()
