"""
Recherche en mode `tfidf` : classement par cosinus à partir des postings exportés par Spark.
Rôle : Ingénieur B (index inversé, S1-14) - utilisé par src/api/main.py (Ingénieur C).

QUOI    : tokenise la requête avec le tokenizer PARTAGÉ, lit les postings des termes dans
          MongoDB, additionne idf_terme x poids_notice, applique les filtres, renvoie le top-k.
POUR QUOI : second moteur de recherche à comparer au mode `text` (Precision@5, S2-06).
POURQUOI  : tout se fait côté Mongo + un peu de Python : Spark n'est PAS sollicité en ligne
            (principe "calcul hors-ligne / service en ligne").
"""
from collections import defaultdict

from src.common.tokenizer import tokenize


def tfidf_search(db, query, limit=5, category=None, year_from=None, year_to=None):
    """Retourne (hits, total) ; hits = [(arxiv_id, score)] triés par score décroissant."""
    # 1. Mêmes règles de découpage que dans Spark. set() : un terme répété compte une fois.
    terms = sorted(set(tokenize(query)))
    if not terms:
        return [], 0
    # 2. Une lecture par terme (clé _id => accès direct par index, très rapide)
    scores = defaultdict(float)
    for doc in db["postings"].find({"_id": {"$in": terms}}):
        idf = doc["idf"]
        for arxiv_id, weight, year, cat in doc["p"]:
            # 3. Filtres appliqués AVANT de classer (même comportement que le mode text)
            if category and cat != category:
                continue
            if year_from is not None and year < year_from:
                continue
            if year_to is not None and year > year_to:
                continue
            # 4. Score = somme sur les termes de la requête de (idf du terme x poids normalisé)
            scores[arxiv_id] += idf * weight
    # Tri décroissant, puis arxiv_id pour un ordre déterministe en cas d'égalité
    ranked = sorted(scores.items(), key=lambda kv: (-kv[1], kv[0]))
    return ranked[:limit], len(ranked)
