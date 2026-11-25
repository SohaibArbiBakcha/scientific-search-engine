"""
Calcul de la Precision@5 (tâche S2-06).

QUOI      : lit les 3 fichiers de notation remplis, applique le vote majoritaire, puis calcule
            P@5 par moteur, par ensemble (dev / test) et par type de requête.
POUR QUOI : comparer l'index texte MongoDB et le TF-IDF Spark avec des chiffres.
POURQUOI  : P@5 = pertinents dans les 5 premiers / 5 (un rang vide compte 0, protocole de
            queries.json). Les requêtes hors sujet sont rapportées à part.
            Le script REFUSE de calculer tant qu'un jugement manque : aucun chiffre inventé.

Usage : python -m src.eval.benchmark_precision      (écrit docs/precision.md)
"""
import csv
import json
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
JUDGES = ("A", "B", "C")


def majority(labels):
    """Vote majoritaire de 3 notes binaires."""
    return int(sum(labels) >= 2)


def precision_at_5(ranked_ids, relevant):
    """Part des 5 premiers rangs occupés par une notice pertinente."""
    return sum(1 for i in ranked_ids[:5] if i in relevant) / 5


def load_labels(folder):
    """{(query_id, arxiv_id): [notes]} ; échoue si une note manque ou n'est pas 0/1."""
    labels = defaultdict(list)
    errors = []
    for judge in JUDGES:
        with open(folder / f"judgments_{judge}.csv", encoding="utf-8-sig", newline="") as f:
            for line, row in enumerate(csv.DictReader(f, delimiter=";"), start=2):
                value = (row["pertinent"] or "").strip()
                if value not in ("0", "1"):
                    errors.append(f"judgments_{judge}.csv ligne {line}")
                    continue
                labels[(row["query_id"], row["arxiv_id"])].append(int(value))
    if errors:
        raise SystemExit(f"{len(errors)} notes manquantes ou invalides, ex. : {errors[:5]}")
    return labels


def main():
    folder = ROOT / "eval"
    data = json.loads((ROOT / "src/eval/queries.json").read_text(encoding="utf-8"))
    key = json.loads((folder / "pool_key.json").read_text(encoding="utf-8"))
    labels = load_labels(folder)
    scores = defaultdict(list)  # (groupe, mode) -> [P@5]
    for q in data["queries"]:
        relevant = {a for (qid, a), votes in labels.items() if qid == q["id"] and majority(votes)}
        for mode in ("text", "tfidf"):
            p5 = precision_at_5(key[q["id"]][mode], relevant)
            if q["type"] == "off_topic":
                scores[(f"{q['split']} - hors sujet", mode)].append(p5)
            else:
                scores[(f"{q['split']} - dans le domaine", mode)].append(p5)
                scores[(f"{q['split']} - {q['type']}", mode)].append(p5)
    lines = ["# Precision@5 (S2-06)", "", "Vote majoritaire de 3 juges, à l'aveugle.", "",
             "| Ensemble | Requêtes | P@5 text | P@5 tfidf |", "|---|---:|---:|---:|"]
    for group in sorted({g for g, _ in scores}):
        t, v = scores[(group, "text")], scores[(group, "tfidf")]
        lines.append(f"| {group} | {len(t)} | {sum(t) / len(t):.2f} | {sum(v) / len(v):.2f} |")
    (ROOT / "docs/precision.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))


if __name__ == "__main__":
    main()
