"""
Pré-annotation automatique (Weak Supervision) des fichiers eval/judgments_*.csv.
Applique des règles sémantiques (mots-clés + synonymes) basées sur le critère de chaque requête,
pour accélérer l'annotation humaine avant revue manuelle.

Usage :
    python scripts/preannotate_judgments.py eval/judgments_A.csv
"""
import csv
import re
import sys
from pathlib import Path

# Règles par query_id : (mots_requis_au_moins_un_groupe_1, mots_requis_groupe_2_optionnel)
# Un article est pré-noté 1 si le texte (titre + résumé) satisfait les groupes définis.
RULES = {
    "q01": ([r"\blora\b", r"low[- ]rank adaptation", r"low[- ]rank matric"], None),
    "q06": ([r"\blora\b", r"low[- ]rank adaptation", r"low[- ]rank matric"], None),
    "q02": ([r"\brlhf\b", r"reward model", r"human feedback", r"human preference"], None),
    "q03": ([r"retrieval[- ]augmented", r"\brag\b"], [r"factual", r"hallucinat", r"truthful", r"faithful", r"verify", r"grounding"]),
    "q04": ([r"direct preference optimization", r"\bdpo\b", r"preference optimization"], None),
    "q09": ([r"direct preference optimization", r"\bdpo\b", r"without.*reward model", r"preference optimization"], None),
    "q05": ([r"nested"], [r"\bner\b", r"named entit", r"entity recognition", r"mention"]),
    "q10": ([r"nested"], [r"\bner\b", r"named entit", r"entity recognition", r"mention"]),
    "q07": ([r"long[- ]context", r"long document", r"sparse attention", r"linear attention", r"flashattention", r"efficient attention", r"kv[- ]cache"], None),
    "q08": ([r"hallucinat", r"factual", r"truthful", r"faithful"], [r"language model", r"\bllm", r"mitigat", r"reduc", r"detect", r"prevent"]),
    "q11": ([r"low[- ]resource"], [r"translation", r"\bnmt\b", r"\bmt\b"]),
    "q12": ([r"multilingual"], [r"evaluat", r"benchmark"]),
    "q13": ([r"summariz", r"summaris"], None),
    "q14": ([r"question answering", r"\bqa\b", r"reading comprehension"], None),
    "q15": ([r"sentiment analysis", r"sentiment classification", r"opinion mining"], None),
    # Requêtes hors-sujet (q16-q20) : domaines physiques/médicaux hors cs.CL
    "q16": ([r"black hole", r"gravitational wave"], None),
    "q17": ([r"melanoma", r"dermoscopy", r"skin lesion"], None),
    "q18": ([r"lithium[- ]ion", r"cathode", r"electrochemical cycling"], None),
    "q19": ([r"protein crystal", r"x[- ]ray diffraction"], None),
    "q20": ([r"crop irrigation", r"soil moisture"], None),
}


def matches_any(text: str, patterns: list[str]) -> bool:
    return any(re.search(p, text) for p in patterns)


def predict_relevance(query_id: str, title: str, abstract: str) -> int:
    text = f"{title} {abstract}".lower()
    rule = RULES.get(query_id)
    if not rule:
        return 0
    group1, group2 = rule
    if not matches_any(text, group1):
        return 0
    if group2 is not None and not matches_any(text, group2):
        return 0
    return 1


def process_file(path: Path) -> None:
    with path.open("r", encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f, delimiter=";")
        fieldnames = reader.fieldnames
        rows = list(reader)

    ones = 0
    for row in rows:
        label = predict_relevance(row["query_id"], row["titre"], row["resume"])
        row["pertinent"] = str(label)
        ones += label

    with path.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=";")
        writer.writeheader()
        writer.writerows(rows)

    print(f"[OK] {path.name} : {len(rows)} lignes pré-annotées ({ones} pertinentes / {len(rows) - ones} non pertinentes)")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python scripts/preannotate_judgments.py <fichier_csv> [...]")
        sys.exit(1)
    for arg in sys.argv[1:]:
        process_file(Path(arg))
