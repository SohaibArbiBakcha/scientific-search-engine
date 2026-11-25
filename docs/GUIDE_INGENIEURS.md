# Guide d'équipe - Sujet 08 (moteur de recherche arXiv)

Point de situation au **24/11/2026** (J9). Ce guide dit, pour chacun des 3 ingénieurs, **ce qui est fait, ce qu'il reste, et les commandes exactes**.
Le README explique le projet ; ce fichier explique **qui fait quoi maintenant**.

---

## Mise à jour du 25/11 (à lire en premier)

Les tableaux plus bas datent du 24/11. Depuis :

| Fait le 25/11 | Preuve |
|---|---|
| Interface web `ui/index.html` (servie sur http://127.0.0.1:8000) | répond en HTTP 200 ; **contrôle visuel à faire (C)** |
| Latence S2-07 (200 requêtes par mode) | `text` p95 207 ms, `tfidf` p95 122 ms (`docs/latency.md`) |
| Idempotence S2-03 | 46 844 notices et 74 439 termes avant et après (`docs/spark_measures.txt`) |
| Mesures Spark S2-05 | JSON 2,19 s / Parquet 1,09 s ; médiane de 3 : 0,375 s |
| Pool de jugements S2-02 | `eval/judgments_A.csv`, `_B`, `_C` : 180 notices chacun |

**Reste à faire**

1. **Les 3 (urgent)** : remplir la colonne `pertinent` (1 ou 0) de votre fichier `eval/judgments_<lettre>.csv`,
   seul et sans ouvrir `eval/pool_key.json`. Puis `python -m src.eval.benchmark_precision`.
2. **A** : capture du DAG Spark UI, installation sur un dossier vierge (S2-09).
3. **B** : captures NoSQL, vidéo (`docs/VIDEO_SCRIPT.md`).
4. **C** : vérifier l'interface dans le navigateur, diapositives (S2-11).
5. **Tous** : compléter le rapport, deux répétitions.

---

## Fin de journée du 25/11

Fait en plus : installation depuis un clone neuf (`scripts/setup.ps1`, 10,9 min), interface vérifiée à l'écran,
captures dans `docs/captures/`, diapositives dans `docs/soutenance_slides.pptx`.
Reste : jugements des 3 juges puis Precision@5, vidéo, revue de sprint, répétitions, test sur les postes de A et C.

---

## 0. À faire par TOUS, tout de suite (10 minutes)

```powershell
git pull                                   # récupère le code de B (postings, mesures, panne, correctifs)
docker compose down -v                     # OBLIGATOIRE : efface les anciens volumes HDFS/Mongo
powershell -ExecutionPolicy Bypass -File scripts/up.ps1
powershell -ExecutionPolicy Bypass -File scripts/check.ps1     # 2 datanodes, 2 workers, 2 shards
powershell -ExecutionPolicy Bypass -File scripts/run_pipeline.ps1   # charge les 46 844 notices
```

**Trois changements qui vous concernent** (tous corrigent des vrais bugs trouvés en testant) :

| Changement | Pourquoi | Conséquence pour vous |
|---|---|---|
| HDFS : chemins de stockage fixés (`/hadoop/dfs/...`) | Après un redémarrage, le namenode se reformatait et les datanodes refusaient de rejoindre le cluster | `docker compose down -v` une fois, puis tout redevient stable |
| Port Mongo publié : **27117** (avant 27017) | Un MongoDB installé sur le PC occupait `localhost:27017` et masquait le cluster Docker (requêtes vides, "no such collection") | Utiliser `mongodb://localhost:27117` ; l'API le prend par défaut |
| Clé de sharding : `{arxiv_id: "hashed"}` | Avec `primary_category` hachée, **93,4 % des documents** tombaient sur un seul shard (74 % des notices sont `cs.CL`). Mesuré, puis corrigé : **50,3 % / 49,7 %** | Rien à faire, c'est dans `init_sharding.js` ; à citer dans le rapport |

Vérifier la fin du pipeline : Mongo doit contenir **46 844** notices et **74 439** termes dans `postings`.

---

## 1. Ingénieur A - Data Science & BI

**Fait** (code déjà dans le dépôt) : ETL PySpark -> Parquet partitionné (S1-09, S1-12), TF-IDF MLlib (S1-10), test d'idempotence (S2-03), benchmark JSON vs Parquet (S2-05, Parquet ~2,2x plus rapide), `mesures_spark.py`.

**À faire**

| # | Tâche | Échéance | Comment |
|---|---|---|---|
| A1 | **S1-02** : valider le cluster sur ton PC | maintenant | §0 ci-dessus, puis dire "OK" à l'équipe |
| A2 | **S2-05** : relever les chiffres finaux | 25/11 | Lancer `benchmark_csv_vs_parquet.py` et `mesures_spark.py` ; garder le plan `explain()` (ligne `PartitionFilters`) et la **capture du DAG** dans Spark UI (http://localhost:8080 -> application -> DAG) |
| A3 | **S2-03** : test d'idempotence complet | 25/11 | Lancer `run_pipeline.ps1` **deux fois de suite**, puis `test_idempotence.py` : mêmes totaux (46 844 Parquet, 46 844 notices, 74 439 postings) |
| A4 | **S2-09** : installation depuis zéro | 26/11 | Sur un dossier vierge : clone -> copier le jsonl -> `up.ps1` -> `run_pipeline.ps1`. Noter le temps et chaque erreur ; corriger le README |
| A5 | Aligner le tokenizer | 26/11 | `tfidf_indexer.py` utilise encore `Tokenizer` MLlib (≠ tokenizer partagé). Sans effet sur la recherche (elle passe par `export_postings.py`) mais à justifier ou aligner |
| A6 | Rapport : section **Volume / Variété** + qualité des données | 27/11 | Comptages brut/nettoyé/doublons, répartition par année (2023 : 13 603, 2024 : 20 689, 2025 : 12 552) |

**Attention** : l'ETL a mis 17 s sur un cluster neuf et 975 s sur un autre run (machine chargée). Mesurer sur une machine au repos et le dire dans le rapport.

---

## 2. Ingénieur B - NoSQL & DevOps (toi)

**Fait**

| Tâche | Livrable | Preuve mesurée |
|---|---|---|
| S1-03 | Dépôt Git, `up.ps1`, `check.ps1`, README | Cluster validé |
| S1-07 | `src/common/tokenizer.py` + tests | 4 tests ; parité Spark/Python **2000/2000** |
| S1-11 | Sharding + index (loader : `mongo_upsert.py`) | **46 844 / 46 844** ; répartition 50,3 % / 49,7 % |
| S1-14 | `export_postings.py` + `tfidf_search.py` + mode `tfidf` de l'API | **74 439** termes ; API en 3 à 25 ms |
| S2-04 | `measures_mongo.py` -> `docs/measures_mongo.md` | Avec `idx_year_cat` : **14 999** docs examinés, sans index : **46 844** (mêmes 14 999 retournés) |
| S2-08 | `chaos_test.py` -> `docs/chaos_log.txt` | Panne de `mongo-shard01` : `$text` **12/12 -> 0/12 -> 12/12** ; lectures par clé **40/40 -> 23/40 -> 40/40** |
| + | Code commenté dans tout le dépôt, `GUIDE`, `Knowlodge/J1, J2, J9` | AST identique avant/après |

**À faire**

| # | Tâche | Échéance | Comment |
|---|---|---|---|
| B1 | **Commit + push** de tout (voir §5) | maintenant | Sans push, A et C ne voient rien |
| B2 | **Cocher le xlsx** : S1-02, S1-03, S1-07, S1-11, S1-14, S2-04, S2-08 | maintenant | Statut "Terminé" (S1-02 après validation de A et C) |
| B3 | Captures d'écran pour le rapport | 26/11 | `docs/measures_mongo.md` (tableaux), `sh.status()`, `getShardDistribution()`, `docs/chaos_log.txt` |
| B4 | **S2-12** : vidéo de secours (2 à 3 min, MP4) | 28/11 | Enregistrer : `up.ps1` -> recherche dans l'UI -> `chaos_test.py`. Mettre le MP4 dans `docs/` |
| B5 | Rapport : section **NoSQL** (sharding, index, panne, clé de sharding) | 27/11 | Raconter le changement de clé : problème mesuré -> correction mesurée |
| B6 | Préparer l'oral : "répartir n'est pas répliquer" | 28/11 | Voir §4 |

**Rejouer la démo de panne** (cluster chargé) : `python src/eval/chaos_test.py` (~3 min, le shard est redémarré automatiquement).

---

## 3. Ingénieur C - Web & Serving

**Fait** : `queries.json` (20 requêtes : 12 dev / 8 test), `docs/architecture.md`, API FastAPI (`/search`, `/notice/{id}`). Le mode `tfidf` **fonctionne maintenant** (branché par B sur les postings).

**À faire** (c'est le chemin critique : il reste le plus de travail ici)

| # | Tâche | Échéance | Comment |
|---|---|---|---|
| C1 | **S1-02** : valider le cluster sur ton PC | maintenant | §0 |
| C2 | **Relire le changement de B dans `src/api/main.py`** | maintenant | Ajout de `search_tfidf()` (remplace l'erreur 503) et port par défaut 27117. Dis-le si tu veux le modifier |
| C3 | **S1-15** : interface web (dossier `ui/` vide) | urgent | Barre de recherche, filtres année/catégorie, 5 résultats avec snippet, appel de l'API ; doit marcher **sans Internet** (pas de CDN) |
| C4 | **S2-02** : pool des résultats anonymisé | 25/11 | Pour chaque requête : top 5 `text` + top 5 `tfidf`, dédoublonnés, ordre mélangé, moteur caché ; fichier de notation pour les 3 juges |
| C5 | **S2-06** : `src/eval/benchmark_precision.py` | 25/11 | Precision@5 = pertinents dans les 5 premiers / 5 ; **réglage sur les 12 dev, résultat final sur les 8 test** ; comparer `text` vs `tfidf` par type de requête |
| C6 | **S2-07** : `src/eval/benchmark_latency.py` | 25/11 | >= 100 requêtes consécutives, mesurer p50 / p95 / p99 et le débit (les 100 premières après un échauffement) |
| C7 | **S2-11** : 6 à 8 diapositives | 27/11 | 8 minutes chrono |

Lancer l'API : `uvicorn src.api.main:app --port 8000` puis http://127.0.0.1:8000/docs.
Exemple : `GET /search?q=machine translation low resource&mode=tfidf&year_from=2023&year_to=2024`.

**Pour l'analyse** : le mode `tfidf` est lexical (pas de synonymes, pas de stemming) ; le mode `text` de Mongo applique un stemming anglais. Les requêtes "reformulation" et "hors sujet" sont celles où ils diffèrent le plus. Pour les requêtes hors sujet (ex. trous noirs), les deux moteurs renvoient des correspondances de mots sans rapport (testé) : à juger notice par notice, ce n'est pas un bug.

---

## 4. Collectif et questions du jury

| Tâche | Échéance | Qui |
|---|---|---|
| S2-02 jugements à l'aveugle (3 juges, sans connaître le moteur) | 25/11 | Tous |
| S2-10 rapport 6 à 10 pages, ventilation des contributions | 27/11 | Tous (A : Volume/qualité, B : NoSQL, C : évaluation/UI) |
| S2-13 deux répétitions chronométrées < 8 min | 28/11 | Tous |

**Questions pièges probables et réponses courtes**

1. *"Pourquoi ne pas répliquer ?"* -> Le sujet demande de **répartir** (sharding : capacité + parallélisme). Le test de panne montre la limite : sans réplica, un shard arrêté = ses données indisponibles (`$text` 0/12, lectures par clé 23/40). La haute disponibilité demande un replica set par shard.
2. *"Pourquoi Spark et pas Pandas ?"* -> Calcul distribué sur HDFS, rejouable, **sans `collect()` des données** ; seuls de petits compteurs reviennent au driver. Parquet partitionné : 2,2x plus rapide qu'un scan JSON.
3. *"TF-IDF contre l'index texte : lequel est meilleur ?"* -> Réponse **par la mesure** (Precision@5 dev/test). TF-IDF ne gère pas les synonymes ; Mongo stemme mais reste lexical. Le plus contraignant des 5V ici : **Variété** (texte libre, LaTeX, langage naturel) plus que Volume (79 Mo).
4. *"Pourquoi cette clé de sharding ?"* -> Clé initiale mesurée : 93,4 % / 6,6 %. `{arxiv_id: hashed}` : 50,3 % / 49,7 %. Compromis : les filtres par catégorie interrogent les 2 shards (scatter-gather).

---

## 5. Commandes Git (B, ce soir)

```powershell
cd "c:\Users\Administrator\Desktop\ismagi\CW3\Big Data\Projects\Sujet 8\scientific-search-engine"
git status
git add -A
git commit -m "B: tfidf postings export + API tfidf mode, mongo measures, shard chaos test, HDFS volume fix, shard key fix, port 27117, comments, README and team guide"
git pull --rebase
git push
```

Puis prévenir A et C : "faites `git pull`, `docker compose down -v`, `up.ps1`, `run_pipeline.ps1`".

---

## 6. Chiffres clés à reprendre dans le rapport

| Mesure | Valeur | Source |
|---|---|---|
| Notices | 46 844 (2023 : 13 603, 2024 : 20 689, 2025 S1 : 12 552) | MANIFEST, ETL |
| Vocabulaire MLlib / termes postings | 10 000 / 74 439 | `tfidf_indexer`, `export_postings` |
| Répartition shards (clé initiale -> finale) | 93,4 % / 6,6 % -> 50,3 % / 49,7 % | `getShardDistribution()` |
| Index : docs examinés avec / sans | 14 999 / 46 844 | `docs/measures_mongo.md` |
| Taille index texte | 65,2 Mo | `docs/measures_mongo.md` |
| Latence API (mesure rapide, 1 requête) | `text` 9 à 77 ms, `tfidf` 4 à 24 ms | à remplacer par le p95 de C6 |
| Panne shard : `$text` / lecture par clé | 12/12 -> 0/12 -> 12/12 ; 40/40 -> 23/40 -> 40/40 | `docs/chaos_log.txt` |
| Parquet vs JSON | ~2,2x plus rapide | `benchmark_csv_vs_parquet.py` (A) |
