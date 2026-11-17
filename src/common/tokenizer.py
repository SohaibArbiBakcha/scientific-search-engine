"""Tokenizer partagé (S1-07). Python pur, aucune dépendance : importé tel quel par Spark (UDF) et par l'API.

Règles (toute modification change les tokens indexés : réindexer Spark + Mongo) :
  1. normalisation Unicode NFKC, minuscules
  2. découpage sur tout ce qui n'est pas [a-z0-9]  (ex: "fine-tuning" -> fine, tuning)
  3. suppression des tokens de moins de 2 caractères et des stop words anglais
Pas de stemming : volontairement simple et identique des deux côtés.
"""
import re
import unicodedata

STOPWORDS = frozenset("""
a about above after again all also am an and any are as at be because been before being below between both
but by can could did do does doing down during each few for from further had has have having he her here hers
him his how i if in into is it its itself just me more most my no nor not of off on once only or other our out
over own same she should so some such than that the their them then there these they this those through to too
under until up us very was we were what when where which while who whom why will with would you your
paper propose proposed present show results use used using based approach method methods
""".split())

_NON_ALNUM = re.compile(r"[^a-z0-9]+")


def tokenize(text):
    """Texte -> liste de tokens. None ou vide -> []."""
    if not text:
        return []
    text = unicodedata.normalize("NFKC", text).lower()
    return [t for t in _NON_ALNUM.split(text) if len(t) >= 2 and t not in STOPWORDS]
