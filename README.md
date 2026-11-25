# Sujet 08 - Moteur de recherche scientifique arXiv (cs.CL)

Projet Big Data & NoSQL - ISMAGI CI3 IA - Dr Paul Menounga Mbilong.

Moteur de recherche sur **46 844 notices** arXiv de la catégorie `cs.CL` (janvier 2023 -> juin 2025).
Pour une requête, il renvoie les **5 articles les plus pertinents** avec titre, extrait, date et lien arXiv,
avec filtres par année et par catégorie. Deux moteurs sont comparés : l'**index texte MongoDB** (`text`)
et un classement **TF-IDF calculé par Spark** (`tfidf`).

> Idée directrice du sujet : **séparer le calcul distribué lourd, fait hors-ligne (HDFS + Spark),
> du service à faible latence, fait en ligne (MongoDB shardé)**. L'application fonctionne ensuite
> **sans aucune connexion Internet**.

---

## 1. Architecture

```
JSONL (46 844 notices, 79 Mo)
   |  scripts/run_pipeline.ps1
   v
HDFS  (1 namenode + 2 datanodes, réplication 2)        <- stockage distribué
   |
   v
Spark (1 master + 2 workers)                           <- calcul hors-ligne
   |-- etl_parquet.py ........ nettoyage + dédoublonnage -> Parquet partitionné par année
   |-- tfidf_indexer.py ...... MLlib TF-IDF -> mots-clés par notice
   |-- mongo_upsert.py ....... export idempotent des notices vers Mongo
   '-- export_postings.py .... index inversé + poids IDF vers Mongo
   v
MongoDB shardé (config server + 2 shards + routeur mongos)   <- service en ligne
   |  collections : notices, postings, tfidf_meta
   v
API FastAPI (/search, /notice/{id})  ->  Interface web
```

| Brique | Rôle | Pourquoi ce choix |
|---|---|---|
| **HDFS** (réplication 2, blocs 16 Mo) | Stocke le brut et le Parquet | Imposé par le sujet ; la réplication survit à la perte d'un datanode |
| **Spark** (2 workers) | ETL, TF-IDF, export des postings | Calcul distribué, **sans Pandas** ni `collect()` sur les données |
| **Parquet partitionné par année** | Format de travail | Colonnaire + *partition pruning* : un filtre sur l'année ne lit qu'un dossier |
| **MongoDB shardé** (2 shards) | Sert les requêtes | Index texte pondéré, répartition horizontale, faible latence |
| **Tokenizer partagé** | Découpe le texte pareil dans Spark et l'API | Sinon l'index et la requête ne se retrouvent pas (voir §5) |
| **FastAPI** | Expose la recherche | Validation des paramètres, doc automatique sur `/docs` |

Détails : [docs/architecture.md](docs/architecture.md), [docs/implementation_plan.md](docs/implementation_plan.md) et **[docs/GUIDE_INGENIEURS.md](docs/GUIDE_INGENIEURS.md)** (qui fait quoi, étape par étape).

---

## 2. Équipe et répartition

| Profil | Périmètre | Fichiers principaux |
|---|---|---|
| **A - Data Science & BI** | HDFS, ETL PySpark, Parquet, TF-IDF MLlib, idempotence, benchmarks Spark | `src/spark/etl_parquet.py`, `tfidf_indexer.py`, `test_idempotence.py`, `benchmark_csv_vs_parquet.py`, `mesures_spark.py` |
| **B - NoSQL & DevOps** | Docker, MongoDB shardé, tokenizer partagé, index inversé, mesures Mongo, démo de panne | `docker-compose.yml`, `scripts/`, `src/common/tokenizer.py`, `src/nosql/`, `src/spark/export_postings.py`, `src/api/tfidf_search.py`, `src/eval/chaos_test.py` |
| **C - Web & Serving** | API FastAPI, interface, requêtes d'évaluation, Precision@5, latence p95, slides | `src/api/main.py`, `src/eval/queries.json`, `ui/` |

Suivi des tâches (Scrum) : `sujet08_suivi_projet_bigdata.xlsx`. Journal pédagogique de B : dossier `Knowlodge/`.

---

## 3. Structure du dépôt

```
scientific-search-engine/
├── docker-compose.yml        # HDFS + Spark + MongoDB shardé (10 conteneurs)
├── config/hadoop.env         # Configuration HDFS (réplication, taille de bloc, chemins)
├── Makefile                  # Raccourcis (sous Windows : utiliser les scripts .ps1)
├── requirements.txt          # Versions Python figées
├── scripts/
│   ├── up.ps1                # Démarre tout le cluster et initialise replica sets + sharding
│   ├── check.ps1             # Valide : 2 datanodes, 2 workers, 2 shards
│   ├── install_deps.ps1      # Installe pymongo dans les conteneurs Spark
│   ├── run_pipeline.ps1      # Pipeline complet HDFS -> Spark -> Mongo (46 844 notices)
│   └── verify_data.py        # Vérifie le sha256 du JSONL
├── data/raw/                 # MANIFEST.json (le .jsonl de 82 Mo n'est pas versionné)
├── src/
│   ├── common/tokenizer.py   # Tokenizer partagé Spark + API
│   ├── data/collect_arxiv.py # Collecteur de l'API arXiv (déjà exécuté, corpus figé)
│   ├── spark/                # Jobs PySpark (ETL, TF-IDF, postings, benchmarks, idempotence)
│   ├── nosql/                # init_sharding.js, mongo_upsert.py, measures_mongo.py
│   ├── api/                  # FastAPI (main.py) + recherche tfidf (tfidf_search.py)
│   └── eval/                 # queries.json (20 requêtes), chaos_test.py
├── tests/                    # pytest + contrôle de parité Spark/Python
├── ui/                       # Interface web (Ingénieur C)
├── docs/                     # architecture, plan, mesures, journal de panne
└── Knowlodge/ (hors dépôt)   # notes quotidiennes "quoi / pour quoi / pourquoi"
```

---

## 4. Démarrage pas à pas (Windows + Docker Desktop, ~8 Go de RAM libres)

**En une commande** (après avoir copié le `.jsonl` dans `data/raw/`) :
`powershell -ExecutionPolicy Bypass -File scripts/setup.ps1`
Le détail des étapes suit.

```powershell
# 1. Données : copier le .jsonl dans data/raw/ puis vérifier l'empreinte
python scripts/verify_data.py                      # doit afficher OK

# 2. Environnement Python
python -m venv .venv ; .venv\Scripts\activate ; pip install -r requirements.txt

# 3. Cluster (HDFS + Spark + Mongo shardé)
powershell -ExecutionPolicy Bypass -File scripts/up.ps1
powershell -ExecutionPolicy Bypass -File scripts/check.ps1     # 2 datanodes, 2 workers, 2 shards

# 4. Pipeline complet : charge les 46 844 notices (HDFS -> Parquet -> Mongo -> postings)
powershell -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1

# 5. API de recherche
$env:MONGO_URI="mongodb://localhost:27117"        # mongos du cluster (pas le MongoDB local du PC)
uvicorn src.api.main:app --port 8000               # puis http://127.0.0.1:8000/docs
```

Interfaces : HDFS http://localhost:9870 - Spark http://localhost:8080 - mongos `localhost:27117`.
Arrêt : `docker compose down` (ajouter `-v` pour **tout effacer**, y compris HDFS et Mongo).

Tous les jobs sont **idempotents** (écriture `overwrite` / `upsert`) : on peut relancer le pipeline sans doublons.

### Exemples d'appels API

```
GET /search?q=sparse attention&mode=text
GET /search?q=machine translation low resource&mode=tfidf&year_from=2023&year_to=2024
GET /search?q=LoRA fine tuning&category=cs.CL&year=2024
GET /notice/2301.00320
```

Réponse : `query`, `mode`, `total_results`, `execution_time_ms` et `hits` (au plus 5 : `arxiv_id`, `title`,
`snippet`, `published_date`, `abs_url`, `score`).

---

## 5. Les deux moteurs de recherche

| | Mode `text` | Mode `tfidf` |
|---|---|---|
| Calcul | Index texte MongoDB (`title` poids 3, `abstract` poids 1) | Spark : TF x IDF, normalisé L2 (cosinus), titre compté 3 fois |
| Stockage | Index `idx_text_search` sur `notices` | Collection `postings` : un document par terme (`idf` + liste de notices) |
| Requête | `$text` + `textScore` | Tokenizer partagé -> lecture des postings -> somme `idf x poids` |
| Stemming | Oui (anglais, fait par Mongo) | Non (volontairement simple) |
| Faiblesse | - | Ne comprend pas les synonymes (à documenter dans l'analyse Precision@5) |

**Tokenizer partagé** (`src/common/tokenizer.py`) : minuscules, découpe sur tout ce qui n'est pas `[a-z0-9]`,
suppression des mots de moins de 2 lettres et des mots vides. `tests/spark_parity_check.py` prouve que Spark
et Python pur produisent exactement les mêmes tokens (2000/2000 notices identiques).
**Toute modification du tokenizer impose de relancer `export_postings.py`.**

---

## 6. Mesures et démonstrations (Sprint 2)

| Besoin | Commande | Résultat |
|---|---|---|
| Idempotence (S2-03) | `spark-submit .../src/spark/test_idempotence.py` | brut = Parquet = 46 844 |
| Parquet vs JSON (S2-05) | `spark-submit .../src/spark/benchmark_csv_vs_parquet.py` | mesuré le 25/11 : 2,19 s (JSON) contre 1,09 s (Parquet) |
| `explain()` + médiane de 3 (S2-05) | `spark-submit .../src/spark/mesures_spark.py` | plan avec `PartitionFilters` |
| Mesures Mongo (S2-04) | `python src/nosql/measures_mongo.py` | `docs/measures_mongo.md` : avec/sans index, répartition des shards, taille des index |
| Panne d'un shard (S2-08) | `python src/eval/chaos_test.py` | `docs/chaos_log.txt` |
| Latence p95 (S2-07) | `python src/eval/benchmark_latency.py` | `docs/latency.md` : p95 207 ms (`text`), 122 ms (`tfidf`) |
| Precision@5 (S2-06) | `python -m src.eval.benchmark_precision` | en attente des 3 notations (`eval/`) |

(`spark-submit ...` signifie : `docker exec -u root spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/app/src/spark/<script>.py`.)

### Démonstration de panne - "Répartir n'est pas répliquer"
`chaos_test.py` envoie des requêtes, arrête `mongo-shard01` en plein milieu (`docker stop`), puis le redémarre.
Chaque shard n'ayant **qu'un exemplaire** de ses données, les recherches qui interrogent tous les shards
(`$text`) échouent pendant la panne : le **sharding** donne de la capacité, seule la **réplication**
(replica set) donnerait la haute disponibilité.

---

## 7. Tests

```powershell
python -m pytest -q tests                      # tokenizer + scoring TF-IDF (sans cluster)
docker cp tests/spark_parity_check.py spark-master:/tmp/
docker exec -u root spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /tmp/spark_parity_check.py
```

---

## 8. Problèmes fréquents

| Symptôme | Cause | Solution |
|---|---|---|
| Datanodes `Exited` / `Incompatible clusterIDs` | Anciens volumes HDFS d'une version précédente | `docker compose down -v` puis `scripts/up.ps1` |
| `SyntaxError` Mongo au démarrage | PowerShell supprime les guillemets des arguments | Déjà corrigé : les commandes passent par stdin (`up.ps1`) |
| `ModuleNotFoundError: pymongo` dans Spark | Conteneurs recréés | `scripts/install_deps.ps1` (appelé par `run_pipeline.ps1`) |
| `ECONNREFUSED 27117` | `mongos` démarré avant le config server | `docker compose restart mongos` |
| Requêtes qui répondent "no such collection" / index vides | Un MongoDB installé sur le PC occupe `localhost:27017` | Utiliser le port **27117** du cluster Docker (`MONGO_URI=mongodb://localhost:27117`) |
| API : HTTP 503 | Mongo arrêté, ou postings absents | Relancer `run_pipeline.ps1` ; en démo de panne, c'est le comportement attendu |

---

## 9. État d'avancement (25/11/2026)

| Tâches | Statut |
|---|---|
| S1-01, S1-03 à S1-14, S2-01 | Fait |
| S1-02 cluster Docker | Validé sur le poste de B ; A et C à confirmer |
| S1-15 interface web | Fait : vérifiée à l'écran (`docs/captures/`) |
| S2-03 idempotence, S2-07 latence, S2-08 panne | Fait : `docs/spark_measures.txt`, `docs/latency.md`, `docs/chaos_log.txt` |
| S2-04 mesures NoSQL, S2-05 mesures Spark | Fait : chiffres et graphe Spark (`docs/captures/spark_sql.png`) |
| S2-09 installation depuis zéro | Fait : `scripts/setup.ps1`, clone neuf et volumes effacés, 10,9 min |
| S2-02 jugements, S2-06 Precision@5 | Outils prêts ; **les 3 juges doivent noter** `eval/judgments_*.csv` |
| S2-10 rapport | Brouillon rédigé, parties à compléter |
| S2-12 vidéo | Scénario prêt (`docs/VIDEO_SCRIPT.md`) ; à enregistrer |
| S2-11 diapositives | Fait : `docs/soutenance_slides.pptx` (à relire ; Precision@5 à compléter) |
| S1-16, S2-13 | À faire |

### Évaluation et mesures

```powershell
uvicorn src.api.main:app --port 8000          # interface web : http://127.0.0.1:8000
python src/eval/benchmark_latency.py          # S2-07 (API lancée) -> docs/latency.md
python -m src.eval.pool_judgments             # S2-02 : crée les fichiers de notation (déjà fait)
python -m src.eval.benchmark_precision        # S2-06 : après les 3 notations -> docs/precision.md
powershell -ExecutionPolicy Bypass -File scripts/measure_spark.ps1   # S2-03 et S2-05
```

### Points ouverts
- `tfidf_indexer.py` (mots-clés) utilise encore le `Tokenizer` MLlib, pas le tokenizer partagé : sans effet sur
  la recherche (qui s'appuie sur `export_postings.py`), à mentionner dans le rapport.
- Le fichier CSV mentionné dans `docs/architecture.md` n'est pas dans le dépôt : l'entrée reste le JSONL.
- Aucun réplica sur les shards : voulu pour la démo de panne, à expliquer au jury.

---

## 10. Données et licence

Source : API officielle arXiv (`export.arxiv.org/api/query`), **métadonnées sous licence CC0 1.0**
(pas de PDF). Empreinte `sha256` du fichier : `3c5cc207b6976625e5c75a35f4ad534c5576208188c3de4391629e2216062640`
(voir `data/raw/MANIFEST.json`). La collecte respecte la règle des 3 secondes entre appels et reprend après coupure
grâce au cache XML local.
