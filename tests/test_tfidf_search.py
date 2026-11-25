"""Tests de src/api/tfidf_search.py avec une fausse base (aucun Mongo nécessaire).

QUOI : vérifie le classement, les filtres et le cas "requête sans terme utile".
POUR QUOI : valider la logique de scoring de l'index inversé (S1-14) avant le test réel.
"""
from src.api.tfidf_search import tfidf_search


class FakeCollection:
    def __init__(self, docs):
        self.docs = docs

    def find(self, query):
        wanted = set(query["_id"]["$in"])
        return [d for d in self.docs if d["_id"] in wanted]


class FakeDb(dict):
    pass


# Deux termes ; p = [arxiv_id, poids, année, catégorie]
POSTINGS = [
    {"_id": "attention", "df": 2, "idf": 2.0,
     "p": [["A", 0.8, 2024, "cs.CL"], ["B", 0.3, 2023, "cs.CL"]]},
    {"_id": "sparse", "df": 2, "idf": 1.0,
     "p": [["B", 0.9, 2023, "cs.CL"], ["C", 0.5, 2024, "cs.LG"]]},
]
DB = FakeDb(postings=FakeCollection(POSTINGS))


def test_ranking_sums_idf_times_weight():
    # A = 2*0.8 = 1.6 ; B = 2*0.3 + 1*0.9 = 1.5 ; C = 1*0.5 = 0.5
    hits, total = tfidf_search(DB, "Sparse ATTENTION", limit=5)
    assert [a for a, _ in hits] == ["A", "B", "C"]
    assert total == 3
    assert round(hits[0][1], 6) == 1.6


def test_filters_applied_before_ranking():
    hits, total = tfidf_search(DB, "sparse attention", category="cs.CL", year_from=2024, year_to=2024)
    assert [a for a, _ in hits] == ["A"] and total == 1


def test_limit_and_empty_query():
    assert len(tfidf_search(DB, "sparse attention", limit=1)[0]) == 1
    assert tfidf_search(DB, "the of and", limit=5) == ([], 0)  # que des stop words
