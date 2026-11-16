# Dossier d'Ingénierie & Plan de Sprint : Moteur de Recherche Scientifique arXiv

> **Projet** : Sujet 08 — Articles scientifiques : un moteur de recherche  
> **Cadre académique** : ISMAGI — CI3 IA (3e année) — Module Big Data & NoSQL (Dr Paul Menounga Mbilong)  
> **Équipe projet** : 3 ingénieurs (1 Profil Data Science & BI + 2 Profils Développeurs Fullstack)  
> **Corpus validé** : `arxiv_cs.CL_2023-01_2025-06.jsonl` (46 844 notices, 79 Mo, Licence CC0 1.0, Période Janv. 2023 → Juin 2025)  
> **Durée** : 2 Sprints (14 jours calendaires, ~35 heures par personne)

---

## 1. Contexte, Données & Objectifs Industriels

### 1.1. Description du Besoin
Le projet consiste à concevoir, déployer et évaluer une plateforme distribuée de recherche d'articles scientifiques.  
L'application doit permettre à un utilisateur (chercheur ou étudiant) d'interroger un corpus spécialisé en Traitement Automatique du Langage Naturel et IA conversationnelle (`cs.CL`), d'appliquer des filtres catégoriels et temporels, et de restituer en temps réel les 5 articles les plus pertinents avec leur titre, extrait (*snippet*), date et lien pérenne arXiv.

Le système démontre l'architecture fondamentale du Big Data : **la stricte séparation entre le calcul distribué lourd hors-ligne (PySpark sur HDFS) et le service transactionnel à faible latence (MongoDB shardé)**.

```mermaid
flowchart LR
    A["Corpus arXiv JSONL<br/>(46 844 notices, 79 Mo)"] --> B["HDFS Distributed Lake<br/>(Blocs 16 Mo répliqués x2)"]
    B --> C["Cluster PySpark<br/>(1 Master + 2 Workers)"]
    C -->|Calcul Batch Hors-ligne| D["Parquet Partitionné<br/>+ Index TF-IDF"]
    D --> E["MongoDB Shardé<br/>(2 Shards + 1 Config + 1 Router)"]
    E -->|Service En Ligne < 50ms| F["Search Gateway API<br/>(FastAPI)"]
    F --> G["Interface Utilisateur<br/>(Recherche, Filtres, Démo)"]
```

### 1.2. Données Validées (Corpus arXiv cs.CL)
Le corpus de travail est figé localement et traçable dans `big data/data/raw/` :
- **Source** : API officielle arXiv (`export.arxiv.org/api/query`), métadonnées sous licence CC0 1.0.
- **Volume** : 46 844 articles complets couvrant 30 mois continus (2023-01 à 2025-06).
- **Intégrité** : Checksum SHA256 `3c5cc207b6976625e5c75a35f4ad534c5576208188c3de4391629e2216062640`.
- **Mode Démo** : Corpus 100 % autonome, permettant une exécution et une soutenance **sans aucune dépendance au réseau Internet**.

---

## 2. Organisation de l'Équipe & Profils de Compétences

Afin de maximiser l'efficacité de l'équipe et d'éliminer les goulots d'étranglement, les responsabilités sont réparties selon les profils techniques des membres :

```mermaid
classDiagram
    class Profil_A {
        +Ingénieur Data Science & BI (Membre A)
        +Ingestion HDFS & Qualité des données
        +Job PySpark ETL (Nettoyage & Parquet)
        +Job PySpark MLlib (Pipeline TF-IDF)
        +Benchmark CSV vs Parquet (Scan & Mo)
        +Tests d'idempotence & Traçabilité
    }
    class Profil_B {
        +Ingénieur NoSQL & DevOps Fullstack (Membre B)
        +Cluster Docker (HDFS + Spark + Mongo)
        +MongoDB Sharding (Config, Shards, Mongos)
        +Index textuel pondéré & Schémas JSON
        +Export Inversé Spark vers MongoDB
        +Script Chaos Engineering (Panne Shard)
    }
    class Profil_C {
        +Ingénieur Fullstack Web & Serving (Membre C)
        +Search Gateway REST (FastAPI)
        +Application Web Interactive (Search UI)
        +Protocole d'Évaluation (20 requêtes types)
        +Mesures Precision@5 & Latences p95
        +Support de Présentation (Slides)
    }
```

| Rôle | Profil | Charge estimée | Périmètre d'action principal |
| :--- | :--- | :---: | :--- |
| **Ingénieur A** | **Data Science & BI** | **24 heures** | Ingestion HDFS, Pipeline PySpark ETL, conversion Parquet partitionné, modélisation TF-IDF distribuée sous Spark MLlib, profiling et qualité des données, métriques de calcul Spark. |
| **Ingénieur B** | **NoSQL & DevOps Fullstack** | **23 heures** | Orchestration Docker Compose, configuration du cluster MongoDB Shardé (2 shards + router `mongos`), stratégie de sharding key, index texte pondéré, script d'injection de panne live (*Chaos engineering*). |
| **Ingénieur C** | **Serving, UI & Évaluation Fullstack** | **20 heures** | Conception de l'API de recherche FastAPI, interface utilisateur web réactive avec filtres et surlignage, création du banc d'évaluation (20 requêtes dev/test), calcul de la Precision@5 et latence p95. |
| **Tous** | **Collectif** | **13 heures / pers.** | Revue de sprint, jugement à l'aveugle de la pertinence des 20 requêtes, rédaction du rapport (6-10 pages), répétition générale chronométrée (8 minutes). |

---

## 3. Matrice Détaillée des Tâches par Sprint (31 Tâches)

Le projet s'exécute en **2 Sprints hebdomadaires** conformément à la feuille de route établie dans le backlog de l'équipe :

### 🚀 Sprint 1 : Socle Technique & Pipeline Bout-en-Bout sur Extrait (Semaine 1)
*Objectif : Valider la chaîne complète (API $\to$ HDFS $\to$ Spark $\to$ Mongo $\to$ UI) sur un extrait de 500 notices.*

| ID Tâche | Description de la Tâche | Rôle | Échéance | Heures | Définition de Terminé (DoD) |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **S1-01** | Cadrage du Sprint 1 : validation périmètre arXiv `cs.CL` et métadonnées. | Tous | J1 (16/11) | 1h | ✅ **Terminé** (Corpus figé, 46 844 notices identifiées). |
| **S1-02** | Démarrage et validation du cluster Docker sur chaque poste. | Tous | J1 (16/11) | 2h | HDFS, Spark (2 workers), MongoDB shardé fonctionnels en local. |
| **S1-03** | Dépôt Git : arborescence modulaire, dépendances fixées, squelette README. | B | J1 (16/11) | 1h | Dépôt cloné par les 3 membres, environnement virtuel reproductible. |
| **S1-04** | Schéma d'architecture & formalisation en français des 3 requêtes cibles. | C | J2 (17/11) | 2h | Diagramme d'architecture et tableau des index validés dans `docs/`. |
| **S1-05** | Collecteur API arXiv : pagination, temporisation 3s, reprise sur coupure. | A | J2 (17/11) | 4h | ✅ **Terminé** (`collect_arxiv.py` opérationnel avec cache local). |
| **S1-06** | Gel du corpus complet et calcul de l'empreinte sha256. | A | J3 (18/11) | 2h | ✅ **Terminé** (`MANIFEST.json` et sha256 validés dans le dépôt). |
| **S1-07** | Module de tokenisation partagé Python (utilisé par Spark et l'API de query). | B | J2 (17/11) | 3h | Test unitaire validant l'égalité des tokens générés côté Spark et API. |
| **S1-08** | Définition des 20 requêtes de test (12 dev / 8 test) avant tout réglage. | C | J3 (18/11) | 2h | Fichier `queries.json` commité et validé par l'ensemble de l'équipe. |
| **S1-09** | Ingestion HDFS et Job Spark ETL : parsing, nettoyage et dédoublonnage. | A | J4 (19/11) | 4h | Traitement exécuté sur le cluster Spark (zéro Pandas), comptages logués. |
| **S1-10** | Pipeline Spark MLlib TF-IDF (Tokenizer, StopWords, CountVectorizer, IDF). | A / B | J4 (19/11) | 4h | Calcul matriciel distribué sans `collect()`, taille du vocabulaire loguée. |
| **S1-11** | Configuration du sharding MongoDB : notices, index texte et loader upsert. | B | J5 (20/11) | 4h | `sh.status()` montre l'utilisation des 2 shards ; rechargement idempotent. |
| **S1-12** | Partitionnement Parquet (`year`, `category`) & rapport de profilage qualité. | A | J5 (20/11) | 3h | Tableaux de métadonnées et partition pruning vérifiés sous HDFS. |
| **S1-13** | Search API FastAPI : `/search?q=...&mode=text|tfidf` et `/notice/{id}`. | C | J5 (20/11) | 5h | L'API sert les requêtes sur l'extrait dans les deux modes. |
| **S1-14** | Exportation de l'index inversé et des poids IDF depuis Spark vers MongoDB. | B | J6 (21/11) | 3h | MongoDB sert les requêtes TF-IDF en direct sans relancer Spark. |
| **S1-15** | Interface web minimale : saisie, filtres et affichage des 5 résultats. | C | J6 (21/11) | 3h | Interface réactive fonctionnelle sans accès Internet. |
| **S1-16** | Revue & Rétrospective Sprint 1 : validation bout-en-bout sur l'extrait. | Tous | J7 (22/11) | 1h | Démonstration collective interne réussie sur données réelles réduites. |

---

### 📈 Sprint 2 : Montée en Charge, Mesures Chiffrées & Démonstration de Panne (Semaine 2)
*Objectif : Exécution sur les 46 844 notices, benchmarks de performance, chaos engineering et préparation de la soutenance.*

| ID Tâche | Description de la Tâche | Rôle | Échéance | Heures | Définition de Terminé (DoD) |
| :--- | :--- | :---: | :---: | :---: | :--- |
| **S2-01** | Lancement et exécution du pipeline complet sur les 46 844 notices. | A | J8 (23/11) | 3h | Données complètes stockées dans Parquet HDFS et MongoDB shardé. |
| **S2-02** | Constitution du pool de résultats et jugements de pertinence à l'aveugle. | Tous | J9 (24/11) | 2h | Évaluation indépendante par les 3 membres sans savoir quel moteur a produit l'ordre. |
| **S2-03** | Test formel d'idempotence : double exécution et vérification des totaux. | A | J9 (24/11) | 2h | Comptages strictement identiques sous Parquet, notices Mongo et postings. |
| **S2-04** | Mesures NoSQL : `.explain("executionStats")`, distribution des shards et index. | B | J9 (24/11) | 3h | Mesures chiffrées (durée, documents examinés vs retournés) avec captures. |
| **S2-05** | Mesures Big Data Spark : `.explain()`, étapes DAG, temps d'exécution (médiane de 3). | A | J10 (25/11) | 3h | Mesure comparative formelle : scan CSV/JSON brut vs Parquet partitionné. |
| **S2-06** | Calcul de la Precision@5 : réglage sur dev (12 requêtes), validation finale sur test (8). | C | J10 (25/11) | 3h | Tableaux de Precision@5 comparant MongoDB Text vs Spark TF-IDF. |
| **S2-07** | Benchmark de latence : mesure du p95 sur au moins 100 requêtes. | C | J10 (25/11) | 2h | Distribution des temps de réponse (p50, p95, p99) et débit stabilisé. |
| **S2-08** | Script de démonstration de panne (arrêt d'un shard pendant la recherche). | B | J10 (25/11) | 3h | Script reproductible démontrant la résilience ou l'erreur retournée par `mongos`. |
| **S2-09** | Script de réinstallation en environnement propre et traçabilité des données. | A | J11 (26/11) | 3h | `make setup && make run` exécutable sur une machine vierge sans erreur. |
| **S2-10** | Rédaction du rapport final (6 à 10 pages) avec ventilation des contributions. | Tous | J12 (27/11) | 4h | Rapport PDF complet incluant l'analyse du V le plus contraignant (Variété/Volume). |
| **S2-11** | Élaboration du support de soutenance (6 à 8 diapositives). | C | J12 (27/11) | 3h | Slides calibrées pour le timing imposé de 8 minutes. |
| **S2-12** | Enregistrement de la vidéo de démonstration de secours (2 à 3 minutes). | B | J13 (28/11) | 2h | Fichier vidéo MP4 embarqué dans le dépôt pour parer à tout aléa en direct. |
| **S2-13** | Répétitions générales (x2) et préparation aux questions du jury. | Tous | J13 (28/11) | 2h | Déroulé chronométré en moins de 8 minutes ; chaque membre maîtrise son oral. |

---

## 4. Contrats Techniques d'Interface & Formats de Données

Pour permettre aux trois ingénieurs de travailler simultanément sans dépendance bloquante, les formats d'échange sont standardisés :

### 4.1. Schéma des Documents dans MongoDB Shardé (`scientific_papers.notices`)
```json
{
  "_id": "2301.00320",
  "arxiv_id": "2301.00320",
  "version": 1,
  "title": "Scaling Language Models with Sparse Mixture of Experts",
  "abstract": "We present a comprehensive evaluation of Sparse Mixture-of-Experts...",
  "authors": ["A. Author", "B. Coauthor"],
  "primary_category": "cs.CL",
  "categories": ["cs.CL", "cs.AI"],
  "published_year": 2023,
  "published_date": "2023-01-15T08:30:00Z",
  "abs_url": "https://arxiv.org/abs/2301.00320",
  "top_tfidf_terms": ["mixture", "experts", "scaling", "routing", "sparse"]
}
```

### 4.2. Indexation & Clé de Sharding (Responsabilité Ingénieur B)
- **Clé de Sharding** : `{ "primary_category": "hashed", "arxiv_id": 1 }` (garantit une répartition équilibrée des blocs sur Shard 1 et Shard 2 sans point chaud).
- **Index Textuel** :
  ```javascript
  db.notices.createIndex(
    { title: "text", abstract: "text" },
    { weights: { title: 3, abstract: 1 }, name: "idx_text_search" }
  );
  ```
- **Index Secondaire pour Filtres** :
  ```javascript
  db.notices.createIndex({ published_year: 1, primary_category: 1 });
  ```

### 4.3. Spécification de l'API de Recherche (Responsabilité Ingénieur C)
- **Endpoint Principal** : `GET /api/v1/search`
  - Paramètres : `q` (chaîne), `mode` (`text` | `tfidf`), `category` (optionnel), `year` (optionnel), `limit` (défaut: 5).
  - Réponse JSON :
    ```json
    {
      "query": "sparse attention mechanism",
      "mode": "text",
      "execution_time_ms": 12.4,
      "total_results": 184,
      "hits": [
        {
          "arxiv_id": "2301.00320",
          "title": "Scaling Language Models...",
          "snippet": "...novel sparse attention mechanism that reduces computation...",
          "published_date": "2023-01-15",
          "abs_url": "https://arxiv.org/abs/2301.00320",
          "score": 4.82
        }
      ]
    }
    ```

---

## 5. Protocole d'Évaluation de la Pertinence (Precision@5)

Conformément à la consigne de la Slide 44, la pertinence est mesurée mathématiquement sur un échantillon de 20 requêtes équilibrées :

### 5.1. Typologie des 20 Requêtes de Test
1. **5 Requêtes Précises / Mots-clés spécialisés** (ex: *"LoRA parameter efficient fine tuning"*, *"RLHF preference optimization"*).
2. **5 Requêtes Conceptuelles / Reformulations** (ex: *"how to make attention faster on long context"*, *"reducing hallucination in summarization"*).
3. **5 Requêtes Larges / Exploratoires** (ex: *"machine translation low resource"*, *"speech recognition acoustic models"*).
4. **5 Requêtes Négatives / Hors-sujet** (ex: *"astrophysics black hole merger"*, *"dermatology skin lesion diagnosis"*).

### 5.2. Métrique et Protocole de Jugement à l'Aveugle
- Pour chaque requête, les 5 premiers résultats retournés par le moteur textuel MongoDB et les 5 premiers issus du modèle TF-IDF Spark sont combinés dans un pool unique anonymisé.
- Chaque membre de l'équipe attribue une note de pertinence binaire ($1$ = pertinent, $0$ = non pertinent) sans connaître le moteur d'origine.
- **Calcul de la Précision@5** :
  $$\text{Precision@5} = \frac{\sum_{i=1}^5 \text{Pertinent}_i}{5}$$
- L'analyse comparera l'impact des synonymes (faiblesse structurelle de TF-IDF documentée dans le rapport) face à l'index textuel inversé.

---

## 6. Protocole de Démonstration de Panne (Chaos Engineering)

L'évaluation en soutenance exige de démontrer en direct le comportement du cluster face à l'arrêt d'un nœud (Slide 10 et 51) :

```mermaid
sequenceDiagram
    autonumber
    actor Jury as Jury / Évaluateur
    participant UI as Application Web
    participant Router as Mongos Router (:27017)
    participant Shard1 as Mongo Shard 01 (Primaire)
    participant Shard2 as Mongo Shard 02 (Primaire)
    
    Jury->>UI: Lancement d'une requête de recherche
    UI->>Router: Requête distribuée
    Router->>Shard1: Scatter request (chunk partition 1)
    Router->>Shard2: Scatter request (chunk partition 2)
    Note over Shard1: ARRÊT BRUTAL (docker stop mongo-shard01)
    Router-->>UI: Échec ou résultat partiel explicité
    Note over UI,Router: Analyse des logs: "Répartir n'est pas répliquer"
```

1. **Scénario d'Échec** : Pendant qu'une série de requêtes est émise sur l'application, l'ingénieur B exécute `docker stop mongo-shard01`.
2. **Observation Technique** : `mongos` tente de contacter le shard arrêté. Ne disposant pas de réplica configuré sur ce shard unique, les requêtes nécessitant des données hébergées sur la partition 1 échouent ou retournent une erreur explicite.
3. **Justification pour le Jury** : Mettre en lumière la différence architecturale fondamentale : **"Répartir n'est pas répliquer"**. Le sharding assure l'évolutivité horizontale en capacité, mais seule la réplication (Replica Set) assure la haute disponibilité en cas de panne matérielle.

---

## 7. Structure Recommandée du Dépôt Git

```text
scientific-search-engine/
├── Makefile                     # Commandes unifiées (make up, make etl, make eval, make demo)
├── docker-compose.yml           # HDFS (4 conteneurs) + Spark (3 conteneurs) + Mongo (4 conteneurs)
├── requirements.txt             # Versions logicielles rigoureusement fixées
├── README.md                    # Mode d'emploi pas-à-pas pour relancer en environnement vierge
├── data/
│   ├── raw/                     # Corpus figé arXiv cs.CL + MANIFEST.json + sha256
│   └── eval_queries.json        # 20 requêtes d'évaluation dev / test
├── src/
│   ├── data/
│   │   ├── hdfs_client.py       # Utilitaire de transfert vers HDFS
│   │   └── data_profiling.py    # Contrôles de complétude et dédoublonnage
│   ├── spark/
│   │   ├── etl_parquet.py       # Parsing, nettoyage et écriture Parquet partitionné
│   │   └── tfidf_indexer.py     # Pipeline distribué Spark MLlib TF-IDF
│   ├── nosql/
│   │   ├── init_sharding.js     # Script d'activation du sharding et index
│   │   └── mongo_upsert.py      # Chargement idempotent par micro-lots
│   ├── api/
│   │   └── main.py              # Serveur REST FastAPI
│   └── eval/
│       ├── benchmark_precision.py # Calcul de Precision@5 et métriques IR
│       ├── benchmark_latency.py   # Mesure de débit et p95 sur 100 requêtes
│       └── chaos_test.py          # Script de simulation de panne de shard
├── ui/
│   └── app.py                   # Interface utilisateur de recherche et monitoring
└── docs/
    ├── rapport_final.pdf        # Rapport académique (6 à 10 pages)
    └── soutenance_slides.pdf    # Présentation (6 à 8 diapositives)
```

---

## 8. Calendrier des Livrables et Critères d'Excellence

| Jalon | Date Limite | Livrable Concret | Responsable |
| :--- | :---: | :--- | :---: |
| **Fin Sprint 1** | **22/11** | Chaîne complète fonctionnelle sur extrait (500 notices) de bout en bout. | Tous |
| **Montée en Charge** | **24/11** | Ingestion des 46 844 notices, Parquet partitionné et Mongo shardé. | Ingénieur A & B |
| **Banc d'Évaluation** | **25/11** | Mesures de Precision@5, latences p95 et comparaison CSV vs Parquet. | Ingénieur A & C |
| **Gel du Code & Démo** | **26/11** | Démonstration hors-ligne validée et vidéo de secours enregistrée. | Ingénieur B |
| **Rapport & Soutenance**| **28/11** | Rapport technique final (PDF) et répétitions de soutenance (8 min). | Tous |
