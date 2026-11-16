# Sujet 08 - Moteur de recherche arXiv cs.CL

Projet Big Data & NoSQL - ISMAGI CI3 IA (Dr Paul Menounga Mbilong).
Moteur de recherche sur 46 844 notices arXiv `cs.CL` (2023-01 -> 2025-06), top 5 résultats avec titre, extrait, date et lien arXiv.
Corpus : API arXiv, licence CC0 1.0, figé et traçable (`data/raw/MANIFEST.json`), démo 100 % hors-ligne.

## Architecture

Séparation stricte : **calcul distribué hors-ligne** (HDFS + Spark) / **service à faible latence** (MongoDB shardé).

```
JSONL (46 844 notices) -> HDFS -> Spark (ETL + TF-IDF) -> Parquet partitionné
                                                       -> MongoDB shardé (2 shards + config + mongos)
                                                       -> API FastAPI -> Interface web
```

| Brique | Rôle | Pourquoi |
|---|---|---|
| HDFS (1 NN + 2 DN, réplication 2) | stockage distribué du brut et du Parquet | exigé par le sujet, tolère la perte d'un nœud |
| Spark (1 master + 2 workers) | ETL, dédoublonnage, TF-IDF MLlib | calcul distribué, sans Pandas |
| MongoDB shardé | service de recherche (index texte + postings TF-IDF) | latence faible, répartition horizontale |
| FastAPI + UI | `/search`, `/notice/{id}`, filtres année/catégorie | exposer le moteur |

## Équipe

| Profil | Périmètre |
|---|---|
| A - Data/BI | HDFS, ETL PySpark, Parquet, MLlib TF-IDF, idempotence |
| B - NoSQL/DevOps | Docker, MongoDB shardé, tokenizer partagé, export postings, démo de panne |
| C - Web/Serving | FastAPI, UI, 20 requêtes d'évaluation, Precision@5, latence p95, slides |

Suivi : `sujet08_suivi_projet_bigdata.xlsx`. Plan détaillé : [docs/implementation_plan.md](docs/implementation_plan.md).

## Démarrage (Windows, Docker Desktop, ~8 Go de RAM libres)

1. Copier `arxiv_cs.CL_2023-01_2025-06.jsonl` dans `data/raw/` (non versionné, 82 Mo).
2. `python scripts/verify_data.py` -> doit afficher `OK` (sha256 `3c5cc207...2640`).
3. `python -m venv .venv && .venv\Scripts\activate && pip install -r requirements.txt`
4. `powershell -ExecutionPolicy Bypass -File scripts/up.ps1` lance HDFS, Spark et Mongo shardé.
5. `powershell -ExecutionPolicy Bypass -File scripts/check.ps1` doit montrer 2 datanodes, 2 workers, 2 shards.

Interfaces : HDFS http://localhost:9870 - Spark http://localhost:8080 - mongos `localhost:27017`.
Arrêt : `docker compose down` (ajouter `-v` pour tout effacer).

## État d'avancement

| Sprint 1 | Statut |
|---|---|
| S1-01 cadrage, S1-05 collecteur, S1-06 gel du corpus | fait |
| S1-02 cluster Docker, S1-03 dépôt Git | fait côté B, à valider par A et C |
| S1-07 tokenizer, S1-09 ETL, S1-10 TF-IDF, S1-11 sharding + loader | à faire |
| S1-12 Parquet, S1-13 API, S1-14 export postings, S1-15 UI | à faire |
| Sprint 2 (échelle complète, évaluation, panne, rapport, soutenance) | à faire |

Ce README est complété à chaque tâche (commandes ETL, API, évaluation, démo de panne).

## Limite connue

Chaque shard n'a pas de réplica : arrêter un shard rend ses données indisponibles. C'est volontaire pour la démo de panne : **répartir n'est pas répliquer**.
